import { Worker, Job } from 'bullmq';
import { redisConnection } from '../config/redis';
import { commentQueue } from '../queues/queue';
import { FirestoreService, Lead } from '../services/firestore';
import { MetaGraphService } from '../services/metaGraph';
import { logActivity } from '../services/activityLog';
import { decryptToken } from '../utils/crypto';
import admin from 'firebase-admin';
import axios from 'axios';

// In-memory active leads cache so 5s conversation sync makes ZERO Firestore reads
const activeLeadsMap = new Map<string, Lead>();
const processedMsgIds = new Set<string>();
let lastLeadsRefreshAt = 0;
const LEADS_REFRESH_INTERVAL_MS = 5 * 60 * 1000; // Refresh from Firestore every 5 minutes max

export function trackActiveLead(lead: Lead) {
  if (lead.id && (lead.stage === 'follow_prompt_sent' || lead.stage === 'whatsapp_sent')) {
    activeLeadsMap.set(lead.id, lead);
  }
}

export function untrackActiveLead(leadId?: string) {
  if (leadId) {
    activeLeadsMap.delete(leadId);
  }
}

function matchesKeyword(text: string, keywords: string[], matchType: 'contains' | 'exact_word' | 'exact_phrase'): boolean {
  const normalizedText = text.trim().toLowerCase();
  
  for (const kw of keywords) {
    const normalizedKw = kw.trim().toLowerCase();
    if (!normalizedKw) continue;

    if (matchType === 'contains') {
      if (normalizedText.includes(normalizedKw)) return true;
    } else if (matchType === 'exact_word') {
      const words = normalizedText.split(/[\s,.;!?]+/);
      if (words.includes(normalizedKw)) return true;
    } else if (matchType === 'exact_phrase') {
      if (normalizedText === normalizedKw) return true;
    }
  }
  return false;
}

// 1. Comment Worker
export const commentWorker = new Worker(
  'instagram-comment-processing',
  async (job: Job) => {
    const { igAccountId, commentId, mediaId, commentText, commenterId, commenterUsername } = job.data;

    // Skip self-comments FIRST before touching dedupe/DB
    if (commenterId && (commenterId === igAccountId)) {
      console.log(`[Comment Worker] Skipping self-comment by account owner: ${commenterId}`);
      return;
    }

    // Short Redis in-flight lock so simultaneous duplicate webhooks don't double-send
    try {
      const locked = await redisConnection.set(`lock_comment:${commentId}`, '1', 'EX', 30, 'NX');
      if (!locked) {
        console.log(`[Dedupe] Comment ${commentId} is currently being processed. Skipping duplicate.`);
        return;
      }
    } catch (_lockErr) {}

    // Read-only deduplication check (only permanently marked AFTER a DM is actually sent)
    const alreadyProcessed = await FirestoreService.isCommentProcessed(commentId);
    if (alreadyProcessed) {
      console.log(`[Dedupe] Comment ${commentId} already processed. Skipping.`);
      return;
    }

    // Find the IG account record (cached)
    let account = await FirestoreService.getIgAccount(igAccountId);
    if (!account || account.status !== 'connected' || !account.encryptedToken) {
      account = await FirestoreService.getConnectedIgAccountCached();
    }

    if (!account || account.status !== 'connected' || !account.encryptedToken) {
      console.warn(`[Comment Worker] IG Account not connected or token missing.`);
      return;
    }

    const accessToken = decryptToken(account.encryptedToken);

    // Find active rules for this media (cached)
    console.log(`[Comment Worker] Looking up active rules for media ID: ${mediaId}`);
    let rules = await FirestoreService.getRulesByMedia(mediaId);

    // If no rules matched directly, check if the rule's mediaId is a substring or suffix of mediaId
    if (!rules || rules.length === 0) {
      const allActive = await FirestoreService.getAllActiveRulesCached();
      rules = allActive.filter((r: any) => r.mediaId === mediaId || mediaId.includes(r.mediaId) || r.mediaId.includes(mediaId));
    }

    if (!rules || rules.length === 0) {
      console.log(`[Comment Worker] No active rules found for media ${mediaId}`);
      await logActivity({
        tenantId: account.tenantId || 'global',
        level: 'warn',
        category: 'comment',
        message: `Skipped comment from @${commenterUsername || commenterId} ("${commentText}") — no active automation rule on media ${mediaId.slice(-6)}`,
        meta: { commentId, mediaId },
      });
      return;
    }

    console.log(`[Comment Worker] Found ${rules.length} active rule(s) for media ${mediaId}`);

    let anyMatched = false;
    for (const rule of rules) {
      if (!rule.id) continue;
      if (!matchesKeyword(commentText, rule.keywords, rule.matchType)) {
        continue;
      }
      anyMatched = true;

      console.log(`[Rule Matched] Rule ${rule.id} matched comment: "${commentText}"`);

      // 1. Post optional public reply (select random variation if available)
      if (rule.publicReplies && rule.publicReplies.length > 0) {
        const randomReply = rule.publicReplies[Math.floor(Math.random() * rule.publicReplies.length)];
        if (randomReply && randomReply.trim()) {
          try {
            await MetaGraphService.postPublicReply(commentId, randomReply.trim(), accessToken);
          } catch (e: any) {
            const pubErr = e?.response?.data?.error?.message || e.message;
            console.error('[Public Reply Failed]', pubErr);
            await logActivity({
              tenantId: rule.tenantId,
              level: 'warn',
              category: 'comment',
              message: `Public reply failed for @${commenterUsername || commenterId}: ${pubErr}`,
              meta: { commentId, mediaId },
            });
          }
        }
      }

      // 2. Send Step 1 Private Reply with "Visit Profile" + "I'm following" buttons
      const payloadString = JSON.stringify({
        ruleId: rule.id,
        step: 'follow_gate',
      });

      // Build profile URL from connected account username
      const profileUrl = account.username
        ? `https://www.instagram.com/${account.username}/`
        : `https://www.instagram.com/`;

      try {
        await MetaGraphService.sendPrivateReplyWithQuickReply(
          account.igUserId,
          commentId,
          rule.step1.text,
          rule.step1.buttonLabel || "I'm following ✅",
          payloadString,
          accessToken,
          profileUrl
        );

        // Record Lead in Firestore
        const lead: Lead = {
          tenantId: rule.tenantId,
          ruleId: rule.id,
          igScopedUserId: commenterId || '',
          username: commenterUsername || '',
          commentId,
          commentText,
          stage: 'follow_prompt_sent',
          followAttempts: 0,
          timestamps: {
            commentedAt: admin.firestore.FieldValue.serverTimestamp(),
            followPromptSentAt: admin.firestore.FieldValue.serverTimestamp(),
          },
        };

        const savedLeadId = await FirestoreService.saveLead(lead);
        await FirestoreService.markCommentProcessed(commentId);
        trackActiveLead({ ...lead, id: savedLeadId });
        await FirestoreService.incrementRuleCounter(rule.id, 'commentsMatched');

        await logActivity({
          tenantId: rule.tenantId,
          level: 'success',
          category: 'dm',
          message: `Sent Step 1 Follow-Gate DM to @${commenterUsername || commenterId} (comment: "${commentText}")`,
          meta: { commentId, mediaId, ruleId: rule.id },
        });
      } catch (err: any) {
        const metaMsg = err?.response?.data?.error?.message || err.message;
        const subcode = err?.response?.data?.error?.error_subcode;
        if (subcode === 2534023 || (metaMsg && metaMsg.includes('already has a reply'))) {
          await FirestoreService.markCommentProcessed(commentId);
        }
        console.error('[Private Reply Error]', err?.response?.data || err.message);
        await FirestoreService.logError(
          rule.tenantId,
          'PRIVATE_REPLY_FAILED',
          metaMsg,
          { commentId, mediaId, username: commenterUsername || commenterId, commentText, subcode }
        );
        await logActivity({
          tenantId: rule.tenantId,
          level: 'error',
          category: 'dm',
          message: `Failed Step 1 DM to @${commenterUsername || commenterId}: ${metaMsg}`,
          meta: { commentId, mediaId, subcode },
        });
      }

      // Process only first matching rule per comment
      break;
    }

    if (!anyMatched) {
      await logActivity({
        tenantId: account.tenantId || 'global',
        level: 'info',
        category: 'comment',
        message: `Ignored comment from @${commenterUsername || commenterId} ("${commentText}") — did not match rule keywords`,
        meta: { commentId, mediaId },
      });
    }
  },
  {
    connection: redisConnection,
    concurrency: 5,
    limiter: {
      max: 700, // Stay well under Meta's 750/hr limit
      duration: 3600000,
    },
  }
);

// 2. Button Tap Worker
export const buttonWorker = new Worker(
  'instagram-button-processing',
  async (job: Job) => {
    const { igAccountId, senderId, payloadString } = job.data;
    console.log(`[Button Worker] Processing job for sender: ${senderId}, payload:`, payloadString);

    let parsedPayload: { ruleId: string; step: string };
    try {
      parsedPayload = JSON.parse(payloadString);
    } catch {
      console.warn(`[Button Worker] Invalid JSON payload: ${payloadString}`);
      return;
    }

    const { ruleId, step } = parsedPayload;
    const rule = await FirestoreService.getRule(ruleId);
    if (!rule) {
      console.warn(`[Button Worker] Rule ${ruleId} not found.`);
      return;
    }

    let account = await FirestoreService.getIgAccount(igAccountId);
    if (!account || !account.encryptedToken) {
      account = await FirestoreService.getConnectedIgAccountCached();
    }

    if (!account || !account.encryptedToken) {
      console.error('[Button Worker] No connected IG account found.');
      return;
    }

    const accessToken = decryptToken(account.encryptedToken);

    // Retrieve or find lead
    const lead = await FirestoreService.getLeadByUserAndRule(ruleId, senderId);
    console.log(`[Button Worker] Lead stage: ${lead?.stage || 'none'}, step: ${step}`);

    // ================= STEP 1: FOLLOW CHECK =================
    if (step === 'follow_gate') {
      if (lead && (lead.stage === 'follow_confirmed' || lead.stage === 'whatsapp_sent' || lead.stage === 'completed')) {
        console.log(`[Button Worker] Lead ${senderId} already passed follow gate. Idempotent skip.`);
        return;
      }

      const isFollowing = await MetaGraphService.checkUserFollowsBusiness(senderId, accessToken);
      console.log(`[Button Worker] Follow check result for ${senderId}: ${isFollowing}`);

      const profileUrl = account.username
        ? `https://www.instagram.com/${account.username}/`
        : `https://www.instagram.com/`;

      if (isFollowing) {
        console.log(`[Button Worker] Follow confirmed for ${senderId}! Delivering PDF immediately...`);

        // 1. Deliver Step 3: Google Drive PDF Download Button Card
        const step3Buttons: Array<{ type: 'web_url' | 'postback'; title: string; url?: string; payload?: string }> = [];
        if (rule.step3.driveLink) {
          step3Buttons.push({
            type: 'web_url',
            title: 'Download PDF 📥',
            url: rule.step3.driveLink,
          });
        }

        const pdfMessageText = rule.step3.text || "You're all set! Here is your download link for the PDF guide. All the best for your future! 🚀";

        await MetaGraphService.sendButtonsMessage(
          account.igUserId,
          senderId,
          pdfMessageText,
          step3Buttons,
          accessToken
        );
        console.log(`[Button Worker] Step 3 PDF delivered successfully to ${senderId}!`);

        // 2. Deliver WhatsApp Community Invite Button Card (Soft Upsell, 1 button)
        if (rule.step2.whatsappLink) {
          await new Promise(r => setTimeout(r, 1200));

          const waInviteText = rule.step2.text || "🎉 Please join our VIP WhatsApp Community for more free study material, model question papers, previous year papers, and exam updates!";
          const waButtons: Array<{ type: 'web_url' | 'postback'; title: string; url?: string; payload?: string }> = [
            {
              type: 'web_url',
              title: 'Join WhatsApp Group 🚀',
              url: rule.step2.whatsappLink,
            },
          ];

          try {
            await MetaGraphService.sendButtonsMessage(
              account.igUserId,
              senderId,
              waInviteText,
              waButtons,
              accessToken
            );
            console.log(`[Button Worker] WhatsApp invite card sent to ${senderId}!`);
          } catch (waErr: any) {
            console.warn(`[Button Worker] WhatsApp invite warning:`, waErr?.response?.data || waErr.message);
          }
        }

        // 3. Mark Lead as Completed
        if (lead && lead.id) {
          lead.stage = 'completed';
          lead.timestamps.followConfirmedAt = admin.firestore.FieldValue.serverTimestamp();
          lead.timestamps.whatsappSentAt = admin.firestore.FieldValue.serverTimestamp();
          lead.timestamps.completedAt = admin.firestore.FieldValue.serverTimestamp();
          await FirestoreService.saveLead(lead);
          untrackActiveLead(lead.id);
        }

        await FirestoreService.incrementRuleCounter(ruleId, 'followersConfirmed');
        await FirestoreService.incrementRuleCounter(ruleId, 'pdfsSent');
        await FirestoreService.incrementRuleCounter(ruleId, 'groupsJoined');
        console.log(`[Button Worker] Full funnel completed for ${senderId}!`);
        await logActivity({
          tenantId: rule.tenantId,
          level: 'success',
          category: 'pdf',
          message: `Follow verified & PDF + WhatsApp invite delivered to @${lead?.username || senderId}`,
          meta: { senderId, ruleId },
        });
      } else {
        // User does not follow yet! Send polite reminder with Visit Profile button
        const currentAttempts = (lead?.followAttempts || 0) + 1;
        console.log(`[Button Worker] User ${senderId} does not follow yet. Attempt #${currentAttempts}`);
        await logActivity({
          tenantId: rule.tenantId,
          level: 'warn',
          category: 'follow_check',
          message: `@${lead?.username || senderId} tapped button but isn't following yet (Attempt #${currentAttempts}/5)`,
          meta: { senderId, ruleId },
        });

        if (currentAttempts >= 5) {
          await MetaGraphService.sendButtonsMessage(
            account.igUserId,
            senderId,
            "We still couldn't confirm your follow. Please give our profile a follow and comment on the post again whenever you're ready!",
            [{ type: 'web_url', title: 'Visit Profile', url: profileUrl }],
            accessToken
          );
          if (lead) {
            lead.stage = 'abandoned';
            lead.followAttempts = currentAttempts;
            lead.timestamps.abandonedAt = admin.firestore.FieldValue.serverTimestamp();
            await FirestoreService.saveLead(lead);
            untrackActiveLead(lead.id);
          }
        } else {
          const retryMsg = rule.retryText || "Hey! It looks like you're not following our profile yet 😅\n\nPlease tap \"Visit Profile\" below to follow us, then tap \"I'm following ✅\"!";
          await MetaGraphService.sendButtonsMessage(
            account.igUserId,
            senderId,
            retryMsg,
            [
              { type: 'web_url', title: 'Visit Profile', url: profileUrl },
              { type: 'postback', title: rule.step1.buttonLabel || "I'm following ✅", payload: payloadString },
            ],
            accessToken
          );

          if (lead) {
            lead.followAttempts = currentAttempts;
            await FirestoreService.saveLead(lead);
            trackActiveLead(lead);
          }
        }
      }
    }

    // ================= STEP 2: WHATSAPP -> PDF =================
    else if (step === 'whatsapp_joined') {
      if (lead && lead.stage === 'completed') {
        console.log(`[Button Worker] Lead ${senderId} already received PDF. Idempotent skip.`);
        return;
      }

      // Step 3 Delivery: Google Drive PDF Link as a clean button card
      console.log(`[Button Worker] Delivering Step 3 PDF button to ${senderId}...`);

      const step3Buttons: Array<{ type: 'web_url' | 'postback'; title: string; url?: string; payload?: string }> = [];
      if (rule.step3.driveLink) {
        step3Buttons.push({
          type: 'web_url',
          title: 'Download PDF 📥',
          url: rule.step3.driveLink,
        });
      }

      await MetaGraphService.sendButtonsMessage(
        account.igUserId,
        senderId,
        rule.step3.text,
        step3Buttons,
        accessToken
      );

      if (lead && lead.id) {
        lead.stage = 'completed';
        lead.timestamps.completedAt = admin.firestore.FieldValue.serverTimestamp();
        await FirestoreService.saveLead(lead);
        untrackActiveLead(lead.id);
      }

      await FirestoreService.incrementRuleCounter(ruleId, 'groupsJoined');
      await FirestoreService.incrementRuleCounter(ruleId, 'pdfsSent');
      console.log(`[Button Worker] Step 3 PDF delivered successfully to ${senderId}!`);
    }
  },
  {
    connection: redisConnection,
    concurrency: 5,
  }
);

/**
 * Real-Time Conversation Watcher (Quota-Safe & Fast)
 *
 * Refreshes open leads from Firestore only once every 5 minutes (plus instant
 * updates when comments arrive) so the 5-second Meta Conversations check performs
 * ZERO Firestore reads per tick.
 */
let watcherRunning = false;

async function refreshActiveLeadsFromFirestore(force = false) {
  const now = Date.now();
  if (!force && now - lastLeadsRefreshAt < LEADS_REFRESH_INTERVAL_MS) {
    return;
  }
  const db = admin.firestore();
  const activeLeadsSnap = await db
    .collection('leads')
    .where('stage', 'in', ['follow_prompt_sent', 'whatsapp_sent'])
    .get();

  activeLeadsMap.clear();
  for (const doc of activeLeadsSnap.docs) {
    activeLeadsMap.set(doc.id, { id: doc.id, ...doc.data() } as Lead);
  }
  lastLeadsRefreshAt = now;
}

async function syncActiveConversations() {
  if (watcherRunning) return;
  watcherRunning = true;

  try {
    await refreshActiveLeadsFromFirestore(false);

    if (activeLeadsMap.size === 0) {
      return;
    }

    const account = await FirestoreService.getConnectedIgAccountCached();
    if (!account || !account.encryptedToken) {
      return;
    }

    const accessToken = decryptToken(account.encryptedToken);

    // Fetch top conversations (1 Graph API call, 0 Firestore reads)
    const convRes = await axios.get(`https://graph.facebook.com/v21.0/${account.igUserId}/conversations`, {
      params: {
        access_token: accessToken,
        fields: 'id,updated_time,participants,messages.limit(2){id,created_time,message,from}',
      },
    });

    const conversations = convRes.data?.data || [];
    const db = admin.firestore();

    for (const [leadId, lead] of Array.from(activeLeadsMap.entries())) {
      if (!lead.igScopedUserId || !lead.ruleId) continue;

      const conv = conversations.find((c: any) =>
        c.participants?.data?.some((p: any) => p.id === lead.igScopedUserId)
      );

      if (!conv || !conv.messages?.data?.length) continue;

      const latestMsg = conv.messages.data[0];
      const isFromUser = latestMsg.from?.id === lead.igScopedUserId;

      if (!isFromUser) continue;
      if (latestMsg.id && processedMsgIds.has(latestMsg.id)) continue;

      // Ensure message occurred AFTER the follow prompt was sent (avoid matching stale pre-comment chat messages)
      const msgTime = new Date(latestMsg.created_time).getTime();
      const promptSec = (lead.timestamps?.followPromptSentAt as any)?._seconds || (lead.timestamps?.commentedAt as any)?._seconds || 0;
      if (promptSec > 0 && msgTime < promptSec * 1000 - 2000) {
        continue;
      }

      const rule = await FirestoreService.getRule(lead.ruleId);
      if (!rule) continue;

      const leadRef = db.collection('leads').doc(leadId);

      // Handle Step 1 -> Step 2 (Follow Gate Check)
      if (lead.stage === 'follow_prompt_sent') {
        if (latestMsg.id) processedMsgIds.add(latestMsg.id);
        console.log(`[AutoSync] Detected user response from @${lead.username || lead.igScopedUserId}: "${latestMsg.message}"`);

        const isFollowing = await MetaGraphService.checkUserFollowsBusiness(lead.igScopedUserId, accessToken);
        console.log(`[AutoSync] Follow check result for @${lead.username || lead.igScopedUserId}: ${isFollowing}`);

        const profileUrl = account.username
          ? `https://www.instagram.com/${account.username}/`
          : `https://www.instagram.com/`;

        if (!isFollowing) {
          const currentAttempts = (lead.followAttempts || 0) + 1;
          console.log(`[AutoSync] @${lead.username} is NOT following. Attempt #${currentAttempts}.`);

          if (currentAttempts >= 5) {
            try {
              await MetaGraphService.sendButtonsMessage(
                account.igUserId,
                lead.igScopedUserId,
                "We still couldn't confirm your follow. Please give our profile a follow and comment on the post again whenever you're ready!",
                [{ type: 'web_url', title: 'Visit Profile', url: profileUrl }],
                accessToken
              );
            } catch (_e) {}
            await leadRef.update({
              stage: 'abandoned',
              followAttempts: currentAttempts,
              'timestamps.abandonedAt': admin.firestore.FieldValue.serverTimestamp(),
            });
            untrackActiveLead(leadId);
          } else {
            const retryMsg = rule.retryText || "Hey! It looks like you're not following our profile yet 😅\n\nPlease tap \"Visit Profile\" below to follow us, then tap \"I'm following ✅\"!";
            try {
              await MetaGraphService.sendButtonsMessage(
                account.igUserId,
                lead.igScopedUserId,
                retryMsg,
                [
                  { type: 'web_url', title: 'Visit Profile', url: profileUrl },
                  { type: 'postback', title: rule.step1.buttonLabel || "I'm following ✅", payload: JSON.stringify({ ruleId: lead.ruleId, step: 'follow_gate' }) },
                ],
                accessToken
              );
              lead.followAttempts = currentAttempts;
              await leadRef.update({ followAttempts: currentAttempts });
              await logActivity({
                tenantId: rule.tenantId,
                level: 'warn',
                category: 'follow_check',
                message: `@${lead.username || lead.igScopedUserId} not following yet — sent retry reminder (${currentAttempts}/5)`,
                meta: { senderId: lead.igScopedUserId, ruleId: lead.ruleId },
              });
            } catch (retryErr: any) {
              const rErr = retryErr?.response?.data?.error?.message || retryErr.message;
              console.error(`[AutoSync] Retry message failed:`, rErr);
              await logActivity({
                tenantId: rule.tenantId,
                level: 'error',
                category: 'follow_check',
                message: `Retry DM failed for @${lead.username || lead.igScopedUserId}: ${rErr}`,
                meta: { senderId: lead.igScopedUserId, ruleId: lead.ruleId },
              });
            }
          }
          continue;
        }

        // User IS following! Deliver PDF Download Card immediately!
        try {
          const step3Buttons: Array<{ type: 'web_url' | 'postback'; title: string; url?: string; payload?: string }> = [];
          if (rule.step3.driveLink) {
            step3Buttons.push({
              type: 'web_url',
              title: 'Download PDF 📥',
              url: rule.step3.driveLink,
            });
          }

          const pdfMessageText = rule.step3.text || "You're all set! Here is your download link for the PDF guide. All the best for your future! 🚀";

          await MetaGraphService.sendButtonsMessage(
            account.igUserId,
            lead.igScopedUserId,
            pdfMessageText,
            step3Buttons,
            accessToken
          );
          console.log(`[AutoSync] Step 3 PDF delivered to @${lead.username || lead.igScopedUserId}!`);

          // Send WhatsApp invite right after (1.2s delay, soft upsell)
          if (rule.step2.whatsappLink) {
            await new Promise(r => setTimeout(r, 1200));
            const waInviteText = rule.step2.text || "🎉 Please join our VIP WhatsApp Community for more free study material, model question papers, previous year papers, and exam updates!";
            try {
              await MetaGraphService.sendButtonsMessage(
                account.igUserId,
                lead.igScopedUserId,
                waInviteText,
                [{ type: 'web_url', title: 'Join WhatsApp Group 🚀', url: rule.step2.whatsappLink }],
                accessToken
              );
            } catch (_waErr) {}
          }

          await leadRef.update({
            stage: 'completed',
            'timestamps.followConfirmedAt': admin.firestore.FieldValue.serverTimestamp(),
            'timestamps.whatsappSentAt': admin.firestore.FieldValue.serverTimestamp(),
            'timestamps.completedAt': admin.firestore.FieldValue.serverTimestamp(),
          });
          untrackActiveLead(leadId);

          await FirestoreService.incrementRuleCounter(lead.ruleId, 'followersConfirmed');
          await FirestoreService.incrementRuleCounter(lead.ruleId, 'pdfsSent');
          await FirestoreService.incrementRuleCounter(lead.ruleId, 'groupsJoined');
          console.log(`[AutoSync] Funnel completed for @${lead.username || lead.igScopedUserId}!`);
          await logActivity({
            tenantId: rule.tenantId,
            level: 'success',
            category: 'pdf',
            message: `AutoSync verified follow & sent PDF + WhatsApp invite to @${lead.username || lead.igScopedUserId}`,
            meta: { senderId: lead.igScopedUserId, ruleId: lead.ruleId },
          });
        } catch (err: any) {
          const pdfErr = err?.response?.data?.error?.message || err.message;
          console.error(`[AutoSync] Failed to deliver PDF:`, pdfErr);
          await FirestoreService.logError(rule.tenantId, 'PDF_DELIVERY_FAILED', pdfErr, {
            username: lead.username || lead.igScopedUserId,
            ruleId: lead.ruleId,
          });
          await logActivity({
            tenantId: rule.tenantId,
            level: 'error',
            category: 'pdf',
            message: `Failed PDF delivery to @${lead.username || lead.igScopedUserId}: ${pdfErr}`,
            meta: { senderId: lead.igScopedUserId, ruleId: lead.ruleId },
          });
        }
      }

      // Handle Step 2 -> Step 3 (Backwards-compatibility: Deliver PDF for any leads still in whatsapp_sent)
      else if (lead.stage === 'whatsapp_sent') {
        if (latestMsg.id) processedMsgIds.add(latestMsg.id);
        const step3Buttons: Array<{ type: 'web_url' | 'postback'; title: string; url?: string; payload?: string }> = [];
        if (rule.step3.driveLink) {
          step3Buttons.push({
            type: 'web_url',
            title: 'Download PDF 📥',
            url: rule.step3.driveLink,
          });
        }

        try {
          await MetaGraphService.sendButtonsMessage(
            account.igUserId,
            lead.igScopedUserId,
            rule.step3.text,
            step3Buttons,
            accessToken
          );

          await leadRef.update({
            stage: 'completed',
            'timestamps.completedAt': admin.firestore.FieldValue.serverTimestamp(),
          });
          untrackActiveLead(leadId);

          await FirestoreService.incrementRuleCounter(lead.ruleId, 'groupsJoined');
          await FirestoreService.incrementRuleCounter(lead.ruleId, 'pdfsSent');
          console.log(`[AutoSync] Catchup: Step 3 PDF delivered to @${lead.username || lead.igScopedUserId}!`);
        } catch (err: any) {
          console.error(`[AutoSync] Failed to deliver Step 3 catchup:`, err?.response?.data || err.message);
        }
      }
    }
  } catch (err: any) {
    console.warn('[AutoSync] Warning:', err?.message || err);
  } finally {
    watcherRunning = false;
  }
}

/**
 * Missed-Comment Safety Net (runs every 2 minutes, 0 Firestore reads when idle)
 * Catches any keyword comments within 7 days that Meta webhooks might drop or delay.
 */
let commentSyncRunning = false;

export async function syncRecentComments(): Promise<number> {
  if (commentSyncRunning) return 0;
  commentSyncRunning = true;
  let queuedCount = 0;

  try {
    const account = await FirestoreService.getConnectedIgAccountCached();
    if (!account || !account.encryptedToken) return 0;
    const accessToken = decryptToken(account.encryptedToken);

    const activeRules = await FirestoreService.getAllActiveRulesCached();
    if (!activeRules.length) return 0;

    // Deduplicate mediaIds across rules
    const seenMediaIds = new Set<string>();
    for (const rule of activeRules) {
      if (!rule.mediaId || seenMediaIds.has(rule.mediaId)) continue;
      seenMediaIds.add(rule.mediaId);

      try {
        const res = await axios.get(`https://graph.facebook.com/v21.0/${rule.mediaId}/comments`, {
          params: {
            fields: 'id,text,timestamp,from,username',
            limit: 15,
            access_token: accessToken,
          },
        });
        const comments = res.data?.data || [];

        for (const comment of comments) {
          if (!comment.id || !comment.text) continue;
          const commenterId = comment.from?.id;
          const commenterUsername = comment.from?.username || comment.username;

          if (commenterId === account.igUserId || commenterUsername === account.username) continue;

          const ageDays = (Date.now() - new Date(comment.timestamp).getTime()) / (1000 * 60 * 60 * 24);
          if (ageDays > 7) continue;

          if (!matchesKeyword(comment.text, rule.keywords, rule.matchType)) continue;

          const seen = await FirestoreService.hasCommentBeenSeenFast(comment.id);
          if (seen) continue;

          console.log(`[CommentSafetyNet] Found missed matching comment ${comment.id} by @${commenterUsername}: "${comment.text}"`);
          await commentQueue.add('process-comment', {
            igAccountId: account.igUserId,
            commentId: comment.id,
            mediaId: rule.mediaId,
            commentText: comment.text,
            commenterId,
            commenterUsername,
          });
          queuedCount++;
          await logActivity({
            tenantId: account.tenantId || 'global',
            level: 'info',
            category: 'safety_net',
            message: `Safety Net caught missed comment from @${commenterUsername || commenterId}: "${comment.text}"`,
            meta: { commentId: comment.id, mediaId: rule.mediaId },
          });
        }
      } catch (_mediaErr) {}
    }
  } catch (_err) {
  } finally {
    commentSyncRunning = false;
  }

  return queuedCount;
}

// Poll conversations every 5s (0 Firestore reads per tick), and missed comments every 2 min
setInterval(syncActiveConversations, 5000);
setTimeout(syncRecentComments, 15000);
setInterval(syncRecentComments, 2 * 60 * 1000);


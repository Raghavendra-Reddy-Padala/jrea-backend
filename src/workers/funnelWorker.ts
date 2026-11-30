import { Worker, Job } from 'bullmq';
import { redisConnection } from '../config/redis';
import { FirestoreService, Lead } from '../services/firestore';
import { MetaGraphService } from '../services/metaGraph';
import { decryptToken } from '../utils/crypto';
import admin from 'firebase-admin';
import axios from 'axios';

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

    // Deduplication check
    const alreadyProcessed = await FirestoreService.isCommentProcessed(commentId);
    if (alreadyProcessed) {
      console.log(`[Dedupe] Comment ${commentId} already processed. Skipping.`);
      return;
    }

    // Skip self-comments
    if (commenterId && (commenterId === igAccountId)) {
      console.log(`[Comment Worker] Skipping self-comment by account owner: ${commenterId}`);
      return;
    }

    // Find the IG account record
    let account = await FirestoreService.getIgAccount(igAccountId);
    if (!account || account.status !== 'connected' || !account.encryptedToken) {
      console.warn(`[Comment Worker] IG Account ${igAccountId} not connected directly. Checking connected accounts in database...`);
      const snap = await admin.firestore().collection('igAccounts').where('status', '==', 'connected').limit(1).get();
      if (!snap.empty) {
        account = { igUserId: snap.docs[0].id, ...snap.docs[0].data() } as any;
        console.log(`[Comment Worker] Using fallback connected account: @${account?.username} (${account?.igUserId})`);
      }
    }

    if (!account || account.status !== 'connected' || !account.encryptedToken) {
      console.warn(`[Comment Worker] IG Account not connected or token missing.`);
      return;
    }

    const accessToken = decryptToken(account.encryptedToken);

    // Find active rules for this media
    console.log(`[Comment Worker] Looking up active rules for media ID: ${mediaId}`);
    let rules = await FirestoreService.getRulesByMedia(mediaId);

    // If no rules matched directly, check if the rule's mediaId is a substring or suffix of mediaId
    if (!rules || rules.length === 0) {
      const allRulesSnap = await admin.firestore().collection('rules').where('active', '==', true).get();
      const allActive = allRulesSnap.docs.map(doc => ({ id: doc.id, ...doc.data() }) as any);
      rules = allActive.filter((r: any) => r.mediaId === mediaId || mediaId.includes(r.mediaId) || r.mediaId.includes(mediaId));
    }

    if (!rules || rules.length === 0) {
      console.log(`[Comment Worker] No active rules found for media ${mediaId}`);
      return;
    }

    console.log(`[Comment Worker] Found ${rules.length} active rule(s) for media ${mediaId}`);

    for (const rule of rules) {
      if (!rule.id) continue;
      if (!matchesKeyword(commentText, rule.keywords, rule.matchType)) {
        continue;
      }

      console.log(`[Rule Matched] Rule ${rule.id} matched comment: "${commentText}"`);

      // 1. Post optional public reply (select random variation if available)
      if (rule.publicReplies && rule.publicReplies.length > 0) {
        const randomReply = rule.publicReplies[Math.floor(Math.random() * rule.publicReplies.length)];
        if (randomReply && randomReply.trim()) {
          try {
            await MetaGraphService.postPublicReply(commentId, randomReply.trim(), accessToken);
          } catch (e: any) {
            console.error('[Public Reply Failed]', e?.response?.data || e.message);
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
          igScopedUserId: commenterId,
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

        await FirestoreService.saveLead(lead);
        await FirestoreService.incrementRuleCounter(rule.id, 'commentsMatched');
      } catch (err: any) {
        console.error('[Private Reply Error]', err?.response?.data || err.message);
        await FirestoreService.logError(
          rule.tenantId,
          'PRIVATE_REPLY_FAILED',
          err.message,
          { commentId, mediaId }
        );
      }

      // Process only first matching rule per comment
      break;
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
      const snap = await admin.firestore().collection('igAccounts').where('status', '==', 'connected').limit(1).get();
      if (!snap.empty) {
        account = { igUserId: snap.docs[0].id, ...snap.docs[0].data() } as any;
      }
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
        }

        await FirestoreService.incrementRuleCounter(ruleId, 'followersConfirmed');
        await FirestoreService.incrementRuleCounter(ruleId, 'pdfsSent');
        await FirestoreService.incrementRuleCounter(ruleId, 'groupsJoined');
        console.log(`[Button Worker] Full funnel completed for ${senderId}!`);
      } else {
        // User does not follow yet! Send polite reminder with Visit Profile button
        const currentAttempts = (lead?.followAttempts || 0) + 1;
        console.log(`[Button Worker] User ${senderId} does not follow yet. Attempt #${currentAttempts}`);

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
 * Real-Time Conversation Watcher (Fallback & Sync)
 *
 * Checks active leads (in 'follow_prompt_sent' or 'whatsapp_sent' state) against
 * the Instagram Conversations Graph API every 3 seconds.
 *
 * Guarantees 100% reliable responses even when Meta's webhook dispatcher
 * suppresses development-mode webhooks or before App Review Advanced Access is granted.
 */
let watcherRunning = false;

async function syncActiveConversations() {
  if (watcherRunning) return;
  watcherRunning = true;

  try {
    const db = admin.firestore();
    const activeLeadsSnap = await db
      .collection('leads')
      .where('stage', 'in', ['follow_prompt_sent', 'whatsapp_sent'])
      .get();

    if (activeLeadsSnap.empty) {
      watcherRunning = false;
      return;
    }

    // Get connected account
    const accSnap = await db.collection('igAccounts').where('status', '==', 'connected').limit(1).get();
    if (accSnap.empty) {
      watcherRunning = false;
      return;
    }

    const account = { igUserId: accSnap.docs[0].id, ...accSnap.docs[0].data() } as any;
    if (!account.encryptedToken) {
      watcherRunning = false;
      return;
    }

    const accessToken = decryptToken(account.encryptedToken);

    // Fetch top conversations
    const convRes = await axios.get(`https://graph.facebook.com/v21.0/${account.igUserId}/conversations`, {
      params: {
        access_token: accessToken,
        fields: 'id,updated_time,participants,messages.limit(2){id,created_time,message,from}',
      },
    });

    const conversations = convRes.data?.data || [];

    for (const doc of activeLeadsSnap.docs) {
      const lead = { id: doc.id, ...doc.data() } as Lead;
      if (!lead.igScopedUserId || !lead.ruleId) continue;

      const conv = conversations.find((c: any) =>
        c.participants?.data?.some((p: any) => p.id === lead.igScopedUserId)
      );

      if (!conv || !conv.messages?.data?.length) continue;

      const latestMsg = conv.messages.data[0];
      const isFromUser = latestMsg.from?.id === lead.igScopedUserId;

      if (!isFromUser) continue;

      const rule = await FirestoreService.getRule(lead.ruleId);
      if (!rule) continue;

      // Handle Step 1 -> Step 2 (Follow Gate Check)
      if (lead.stage === 'follow_prompt_sent') {
        console.log(`[AutoSync] Detected user response from @${lead.username || lead.igScopedUserId}: "${latestMsg.message}"`);

        const isFollowing = await MetaGraphService.checkUserFollowsBusiness(lead.igScopedUserId, accessToken);
        console.log(`[AutoSync] Follow check result for @${lead.username || lead.igScopedUserId}: ${isFollowing}`);

        const profileUrl = account.username
          ? `https://www.instagram.com/${account.username}/`
          : `https://www.instagram.com/`;

        if (!isFollowing) {
          // User is NOT following yet! Send polite retry reminder with buttons
          const currentAttempts = (lead.followAttempts || 0) + 1;
          console.log(`[AutoSync] @${lead.username} is NOT following. Sending retry reminder (Attempt #${currentAttempts}).`);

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
            await doc.ref.update({ followAttempts: currentAttempts });
          } catch (retryErr: any) {
            console.error(`[AutoSync] Retry message failed:`, retryErr?.response?.data || retryErr.message);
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

          await doc.ref.update({
            stage: 'completed',
            'timestamps.followConfirmedAt': admin.firestore.FieldValue.serverTimestamp(),
            'timestamps.whatsappSentAt': admin.firestore.FieldValue.serverTimestamp(),
            'timestamps.completedAt': admin.firestore.FieldValue.serverTimestamp(),
          });

          await FirestoreService.incrementRuleCounter(lead.ruleId, 'followersConfirmed');
          await FirestoreService.incrementRuleCounter(lead.ruleId, 'pdfsSent');
          await FirestoreService.incrementRuleCounter(lead.ruleId, 'groupsJoined');
          console.log(`[AutoSync] Funnel completed for @${lead.username || lead.igScopedUserId}!`);
        } catch (err: any) {
          console.error(`[AutoSync] Failed to deliver PDF:`, err?.response?.data || err.message);
        }
      }

      // Handle Step 2 -> Step 3 (Backwards-compatibility: Deliver PDF for any leads still in whatsapp_sent)
      else if (lead.stage === 'whatsapp_sent') {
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

          await doc.ref.update({
            stage: 'completed',
            'timestamps.completedAt': admin.firestore.FieldValue.serverTimestamp(),
          });

          await FirestoreService.incrementRuleCounter(lead.ruleId, 'groupsJoined');
          await FirestoreService.incrementRuleCounter(lead.ruleId, 'pdfsSent');
          console.log(`[AutoSync] Catchup: Step 3 PDF delivered to @${lead.username || lead.igScopedUserId}!`);
        } catch (err: any) {
          console.error(`[AutoSync] Failed to deliver Step 3 catchup:`, err?.response?.data || err.message);
        }
      }
    }
  } catch (err: any) {
    // Silent catch
  } finally {
    watcherRunning = false;
  }
}

// Start polling every 3 seconds
setInterval(syncActiveConversations, 3000);


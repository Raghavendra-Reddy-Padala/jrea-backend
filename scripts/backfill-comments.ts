import dotenv from 'dotenv';
import path from 'path';
dotenv.config({ path: path.resolve(__dirname, '../.env') });

import axios from 'axios';
import { db } from '../src/config/firebase';
import { FirestoreService, Lead } from '../src/services/firestore';
import { MetaGraphService } from '../src/services/metaGraph';
import { decryptToken } from '../src/utils/crypto';
import admin from 'firebase-admin';

const GRAPH_BASE = 'https://graph.facebook.com/v21.0';

function matchesKeyword(text: string, keywords: string[], matchType: 'contains' | 'exact_word' | 'exact_phrase'): boolean {
  const normalizedText = text.trim().toLowerCase();
  for (const kw of keywords) {
    const normalizedKw = kw.trim().toLowerCase();
    if (!normalizedKw) continue;
    if (matchType === 'contains' && normalizedText.includes(normalizedKw)) return true;
    if (matchType === 'exact_word' && normalizedText.split(/[\s,.;!?]+/).includes(normalizedKw)) return true;
    if (matchType === 'exact_phrase' && normalizedText === normalizedKw) return true;
  }
  return false;
}

async function main() {
  console.log('=== JREA Backfill Old Comments Tool ===\n');

  // 1. Fetch connected account
  const snap = await db.collection('igAccounts').where('status', '==', 'connected').limit(1).get();
  if (snap.empty) {
    console.error('No connected Instagram account found in database.');
    process.exit(1);
  }

  const accountDoc = snap.docs[0];
  const account = { igUserId: accountDoc.id, ...accountDoc.data() } as any;
  const accessToken = decryptToken(account.encryptedToken);
  console.log(`Connected Account: @${account.username} (${account.igUserId})`);

  // 2. Fetch active rules
  const rulesSnap = await db.collection('rules').where('active', '==', true).get();
  if (rulesSnap.empty) {
    console.error('No active automation rules found in database.');
    process.exit(1);
  }

  const rules = rulesSnap.docs.map(d => ({ id: d.id, ...d.data() }) as any);
  console.log(`Found ${rules.length} active rule(s):`);
  for (const r of rules) {
    console.log(`- Rule ID: ${r.id} | Media: ${r.mediaId} | Keywords: ${r.keywords.join(', ')}`);
  }

  // 3. For each rule, fetch comments on the media
  for (const rule of rules) {
    console.log(`\n--------------------------------------------------`);
    console.log(`Processing Media: ${rule.mediaId} for Rule: ${rule.id}...`);

    let comments: any[] = [];
    try {
      let nextUrl: string | null = `${GRAPH_BASE}/${rule.mediaId}/comments?fields=id,text,timestamp,from,username&limit=100&access_token=${accessToken}`;
      while (nextUrl) {
        const res: any = await axios.get(nextUrl);
        const data = res.data?.data || [];
        comments = comments.concat(data);
        nextUrl = res.data?.paging?.next || null;
      }
    } catch (err: any) {
      console.error(`Failed to fetch comments for media ${rule.mediaId}:`, err?.response?.data || err.message);
      continue;
    }

    console.log(`Total comments on media: ${comments.length}`);

    let processedCount = 0;
    let skippedCount = 0;
    let matchedCount = 0;

    for (const comment of comments) {
      const commentId = comment.id;
      const commentText = comment.text || '';
      const commenterId = comment.from?.id;
      const commenterUsername = comment.from?.username || comment.username || 'user';
      const commentTime = new Date(comment.timestamp);
      const ageInDays = (Date.now() - commentTime.getTime()) / (1000 * 60 * 60 * 24);

      // Skip self-comments
      if (commenterId === account.igUserId || commenterUsername === account.username) {
        skippedCount++;
        continue;
      }

      // Check if keyword matches
      if (!matchesKeyword(commentText, rule.keywords, rule.matchType)) {
        continue;
      }

      matchedCount++;

      // Check deduplication in Firestore leads
      const alreadyProcessed = await FirestoreService.isCommentProcessed(commentId);
      if (alreadyProcessed) {
        console.log(`[Skipped] Comment ${commentId} from @${commenterUsername} ("${commentText}") already processed.`);
        skippedCount++;
        continue;
      }

      // Check Meta 7-day policy for Private Reply
      if (ageInDays > 7) {
        console.warn(`[Expired] Comment ${commentId} from @${commenterUsername} ("${commentText}") is ${ageInDays.toFixed(1)} days old (> 7 days). Meta prohibits private replies older than 7 days.`);
        continue;
      }

      console.log(`\n[Action Needed] Comment ${commentId} from @${commenterUsername} ("${commentText}") [${ageInDays.toFixed(1)}d ago]:`);

      // 1. Post Public Reply (if configured)
      if (rule.publicReplies && rule.publicReplies.length > 0) {
        const randomReply = rule.publicReplies[Math.floor(Math.random() * rule.publicReplies.length)];
        if (randomReply && randomReply.trim()) {
          try {
            await MetaGraphService.postPublicReply(commentId, randomReply.trim(), accessToken);
            console.log(`  ✅ Posted public reply: "${randomReply.trim()}"`);
          } catch (e: any) {
            console.warn(`  ⚠️ Public reply warning:`, e?.response?.data?.error?.message || e.message);
          }
        }
      }

      // 2. Send Private Reply with Step 1 Buttons
      const payloadString = JSON.stringify({
        ruleId: rule.id,
        step: 'follow_gate',
      });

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
        console.log(`  ✅ Sent Step 1 Button Card DM to @${commenterUsername}`);

        // Record Lead in Firestore
        const lead: Lead = {
          tenantId: rule.tenantId,
          ruleId: rule.id,
          igScopedUserId: commenterId,
          username: commenterUsername,
          commentId,
          commentText,
          stage: 'follow_prompt_sent',
          followAttempts: 0,
          timestamps: {
            commentedAt: admin.firestore.Timestamp.fromDate(commentTime),
            followPromptSentAt: admin.firestore.FieldValue.serverTimestamp(),
          },
        };

        await FirestoreService.saveLead(lead);
        await FirestoreService.markCommentProcessed(commentId);
        await FirestoreService.incrementRuleCounter(rule.id, 'commentsMatched');
        processedCount++;

        // Add a gentle 1.5s delay between sends to respect rate limits
        await new Promise(r => setTimeout(r, 1500));
      } catch (sendErr: any) {
        console.error(`  ❌ Failed to send DM to @${commenterUsername}:`, sendErr?.response?.data || sendErr.message);
      }
    }

    console.log(`\nSummary for Media ${rule.mediaId}:`);
    console.log(`- Total comments fetched: ${comments.length}`);
    console.log(`- Matched keywords: ${matchedCount}`);
    console.log(`- Successfully backfilled & sent DM: ${processedCount}`);
    console.log(`- Skipped (already done / self): ${skippedCount}`);
  }

  console.log('\n=== Backfill Complete ===');
  process.exit(0);
}

main().catch(err => {
  console.error('Fatal error during backfill:', err);
  process.exit(1);
});

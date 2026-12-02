import { Router, Request, Response } from 'express';
import crypto from 'crypto';
import { commentQueue, buttonQueue } from '../queues/queue';
import { logActivity } from '../services/activityLog';

export const webhookRouter = Router();

/**
 * Meta Webhook Verification Endpoint (GET)
 */
webhookRouter.get('/instagram', (req: Request, res: Response) => {
  const mode = req.query['hub.mode'];
  const token = req.query['hub.verify_token'];
  const challenge = req.query['hub.challenge'];

  if (mode === 'subscribe' && token === process.env.META_WEBHOOK_VERIFY_TOKEN) {
    console.log('[Webhook Verification] Successfully verified Meta webhook challenge');
    return res.status(200).send(challenge);
  }

  console.warn('[Webhook Verification] Token mismatch or invalid mode');
  return res.sendStatus(403);
});

/**
 * Validates Meta's X-Hub-Signature-256 header.
 */
export function verifyMetaSignature(req: Request, buf: Buffer) {
  const signature = req.headers['x-hub-signature-256'] as string;
  if (!signature) {
    if (process.env.NODE_ENV === 'production') {
      throw new Error('Missing X-Hub-Signature-256 header');
    }
    console.warn('[Webhook Signature] Missing X-Hub-Signature-256 header in development mode. Proceeding.');
    return;
  }

  const expectedSignature = 'sha256=' + crypto
    .createHmac('sha256', process.env.META_APP_SECRET || '')
    .update(buf)
    .digest('hex');

  const sigBuf = Buffer.from(signature);
  const expBuf = Buffer.from(expectedSignature);

  if (sigBuf.length !== expBuf.length || !crypto.timingSafeEqual(sigBuf, expBuf)) {
    if (process.env.NODE_ENV === 'production') {
      throw new Error('Invalid webhook signature');
    }
    console.warn('[Webhook Signature Warning] Signature mismatch in development mode. Proceeding so you can test.');
  }
}

/**
 * Meta Webhook Event Receiver (POST)
 */
webhookRouter.post('/instagram', async (req: Request, res: Response) => {
  // Always acknowledge immediately with 200 OK
  res.status(200).send('EVENT_RECEIVED');

  const body = req.body;
  console.log('[Webhook POST Received]', JSON.stringify(body, null, 2));

  if (body.object !== 'instagram' && body.object !== 'page') {
    console.log('[Webhook] Ignored object type:', body.object);
    return;
  }

  for (const entry of body.entry || []) {
    const igAccountId = entry.id;

    // 1. Process Comments (changes feed)
    if (entry.changes) {
      for (const change of entry.changes) {
        console.log(`[Webhook Change] Field: ${change.field}`);
        if (change.field === 'comments') {
          const value = change.value;
          // value contains: id, text, media: { id }, from: { id, username }
          console.log(`[Webhook Comment Details] ID: ${value?.id}, Text: "${value?.text}", Media: ${value?.media?.id}, From: @${value?.from?.username} (${value?.from?.id})`);
          if (value && value.id && value.text && value.media) {
            await commentQueue.add('process-comment', {
              igAccountId,
              commentId: value.id,
              mediaId: value.media.id,
              commentText: value.text,
              commenterId: value.from?.id,
              commenterUsername: value.from?.username,
            });
            console.log(`[Webhook] Queued comment ${value.id} for processing.`);
            if (value.from?.id !== igAccountId) {
              await logActivity({
                tenantId: 'global',
                level: 'info',
                category: 'webhook',
                message: `Received comment from @${value.from?.username || 'user'}: "${value.text}"`,
                meta: { commentId: value.id, mediaId: value.media.id },
              });
            }
          }
        } else if (change.field === 'messages') {
          // Some Instagram API setups deliver messaging under changes
          const value = change.value;
          const senderId = value?.sender?.id || value?.from?.id;
          const payload = value?.message?.quick_reply?.payload || value?.postback?.payload;
          console.log(`[Webhook Change Messages] From: ${senderId}, Payload:`, payload, 'Text:', value?.message?.text);
          if (senderId) {
            let payloadStr = payload;
            if (!payloadStr) {
              try {
                const { db } = require('../config/firebase');
                const leadSnap = await db.collection('leads').where('igScopedUserId', '==', senderId).get();
                if (!leadSnap.empty) {
                  const sorted = leadSnap.docs.sort((a: any, b: any) => {
                    const tA = a.data()?.timestamps?.commentedAt?._seconds || 0;
                    const tB = b.data()?.timestamps?.commentedAt?._seconds || 0;
                    return tB - tA;
                  });
                  const leadData = sorted[0].data();
                  if (leadData.stage === 'follow_prompt_sent') {
                    payloadStr = JSON.stringify({ ruleId: leadData.ruleId, step: 'follow_gate' });
                  } else if (leadData.stage === 'whatsapp_sent') {
                    payloadStr = JSON.stringify({ ruleId: leadData.ruleId, step: 'whatsapp_joined' });
                  }
                }
              } catch (_err) {}
            }
            if (payloadStr) {
              await buttonQueue.add('process-button', {
                igAccountId,
                senderId,
                payloadString: payloadStr,
                messageId: value?.message?.mid,
              });
              console.log(`[Webhook] Queued message/button from changes for ${senderId}`);
            }
          }
        }
      }
    }

    // 2. Process Direct Messages and Quick Reply Taps
    if (entry.messaging) {
      for (const msgEvent of entry.messaging) {
        const senderId = msgEvent.sender?.id;
        const recipientId = msgEvent.recipient?.id; // This is the business IG account ID

        const qrPayload = msgEvent.message?.quick_reply?.payload;
        const pbPayload = msgEvent.postback?.payload;
        console.log(`[Webhook Messaging] From: ${senderId}, To: ${recipientId}, QuickReply: ${qrPayload}, Postback: ${pbPayload}, Text: ${msgEvent.message?.text}`);

        // Skip messages sent BY the business account (echoes)
        if (senderId === igAccountId || senderId === recipientId) {
          console.log(`[Webhook Messaging] Skipping echo from business account ${senderId}`);
          continue;
        }

        let finalPayload = qrPayload || pbPayload;

        // If we have a quick_reply or postback payload, queue it immediately
        if (finalPayload) {
          await buttonQueue.add('process-button', {
            igAccountId: recipientId || igAccountId, // Use recipient as the business account
            senderId,
            payloadString: finalPayload,
            messageId: msgEvent.message?.mid,
          });
          console.log(`[Webhook] Queued quick_reply/postback for ${senderId}, payload: ${finalPayload}`);
          continue;
        }

        // No explicit payload — fallback: infer from lead stage
        if (senderId) {
          try {
            const { db } = require('../config/firebase');
            const leadSnap = await db.collection('leads').where('igScopedUserId', '==', senderId).get();
            if (!leadSnap.empty) {
              const sorted = leadSnap.docs.sort((a: any, b: any) => {
                const tA = a.data()?.timestamps?.commentedAt?._seconds || 0;
                const tB = b.data()?.timestamps?.commentedAt?._seconds || 0;
                return tB - tA;
              });
              const leadData = sorted[0].data();
              if (leadData.stage === 'follow_prompt_sent') {
                finalPayload = JSON.stringify({ ruleId: leadData.ruleId, step: 'follow_gate' });
                console.log(`[Webhook] Inferred follow_gate from lead stage for ${senderId}`);
              } else if (leadData.stage === 'whatsapp_sent') {
                finalPayload = JSON.stringify({ ruleId: leadData.ruleId, step: 'whatsapp_joined' });
                console.log(`[Webhook] Inferred whatsapp_joined from lead stage for ${senderId}`);
              }
            }
          } catch (inferErr: any) {
            console.error('[Webhook] Lead infer error:', inferErr.message);
          }
        }

        if (finalPayload) {
          await buttonQueue.add('process-button', {
            igAccountId: recipientId || igAccountId,
            senderId,
            payloadString: finalPayload,
            messageId: msgEvent.message?.mid,
          });
          console.log(`[Webhook] Queued inferred button processing for ${senderId}`);
        }
      }
    }
  }
});

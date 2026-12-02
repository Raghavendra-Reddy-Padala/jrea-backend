import { Router, Request, Response, NextFunction } from 'express';
import admin from 'firebase-admin';
import { db } from '../config/firebase';
import { FirestoreService, Tenant, AutomationRule, Lead } from '../services/firestore';
import { MetaGraphService } from '../services/metaGraph';
import { encryptToken, decryptToken } from '../utils/crypto';
import { untrackActiveLead, syncRecentComments } from '../workers/funnelWorker';
import { getActivityLogs, logActivity } from '../services/activityLog';
import { commentQueue, buttonQueue } from '../queues/queue';
import { redisConnection } from '../config/redis';

export const apiRouter = Router();

// Extend Express Request with authenticated tenant
export interface AuthRequest extends Request {
  user?: admin.auth.DecodedIdToken;
  tenant?: Tenant;
}

/**
 * Authentication Middleware: Validates Firebase ID Token and loads Tenant.
 */
export async function requireAuth(req: AuthRequest, res: Response, next: NextFunction) {
  if (req.method === 'OPTIONS') {
    return next();
  }

  const authHeader = req.headers.authorization;
  if (!authHeader || !authHeader.startsWith('Bearer ')) {
    return res.status(401).json({ error: 'Missing or malformed Authorization header' });
  }

  const token = authHeader.split('Bearer ')[1];
  try {
    const decoded = await admin.auth().verifyIdToken(token);
    req.user = decoded;

    // Load or create tenant for user
    let tenant = await FirestoreService.getTenantByUid(decoded.uid);
    if (!tenant) {
      tenant = await FirestoreService.upsertTenant(
        decoded.uid,
        decoded.email || 'user@example.com',
        decoded.name || 'Client'
      );
    }
    req.tenant = tenant;
    next();
  } catch (err: any) {
    return res.status(401).json({ error: 'Invalid or expired Firebase ID token', details: err.message });
  }
}

apiRouter.use(requireAuth);

/**
 * GET /api/me
 * Returns current tenant and IG connection status.
 */
apiRouter.get('/me', async (req: AuthRequest, res: Response) => {
  const tenant = req.tenant!;
  const igAccount = await FirestoreService.getIgAccountByTenant(tenant.id!);

  // Never return encrypted token to client
  let accountInfo = null;
  if (igAccount) {
    accountInfo = {
      igUserId: igAccount.igUserId,
      username: igAccount.username,
      profilePic: igAccount.profilePic,
      status: igAccount.status,
      tokenExpiresAt: igAccount.tokenExpiresAt,
    };
  }

  return res.json({
    tenant: {
      id: tenant.id,
      name: tenant.name,
      email: tenant.email,
      role: tenant.role,
    },
    instagramAccount: accountInfo,
  });
});

/**
 * POST /api/instagram/disconnect
 */
apiRouter.post('/instagram/disconnect', async (req: AuthRequest, res: Response) => {
  const tenant = req.tenant!;
  await FirestoreService.disconnectIgAccount(tenant.id!);
  return res.json({ success: true, message: 'Instagram disconnected successfully' });
});

/**
 * POST /api/instagram/connect-token
 * Connects Instagram using a developer or tester token directly
 */
apiRouter.post('/instagram/connect-token', async (req: AuthRequest, res: Response) => {
  const tenant = req.tenant!;
  const { accessToken, igUserId } = req.body;

  if (!accessToken || typeof accessToken !== 'string' || !accessToken.trim()) {
    return res.status(400).json({ error: 'Instagram Access Token is required' });
  }

  const cleanToken = accessToken.trim();
  const cleanIgUserId = igUserId && typeof igUserId === 'string' ? igUserId.trim() : undefined;

  try {
    console.log('[Connect Token] Resolving IG account for token ending in:', cleanToken.slice(-8), 'with preferred ID:', cleanIgUserId);
    const accountInfo = await MetaGraphService.getConnectedInstagramAccount(cleanToken, cleanIgUserId);
    console.log('[Connect Token] Resolved account:', accountInfo.igUserId, accountInfo.username);

    const encryptedToken = encryptToken(cleanToken);
    const tokenExpiresAt = new Date(Date.now() + 60 * 24 * 3600 * 1000); // 60 days

    await FirestoreService.saveIgAccount({
      igUserId: accountInfo.igUserId,
      tenantId: tenant.id!,
      username: accountInfo.username,
      profilePic: accountInfo.profilePic,
      encryptedToken,
      tokenExpiresAt,
      status: 'connected',
      updatedAt: new Date(),
    });

    // After saving, fetch real username from IG if we got a placeholder
    if (accountInfo.username === 'instagram_user') {
      try {
        const profileRes = await require('axios').default.get(`https://graph.facebook.com/v21.0/${accountInfo.igUserId}`, {
          params: { access_token: cleanToken, fields: 'id,username,profile_picture_url' },
        });
        if (profileRes.data?.username) {
          accountInfo.username = profileRes.data.username;
          accountInfo.profilePic = profileRes.data.profile_picture_url;
          await FirestoreService.saveIgAccount({
            igUserId: accountInfo.igUserId,
            tenantId: tenant.id!,
            username: accountInfo.username,
            profilePic: accountInfo.profilePic,
            encryptedToken,
            tokenExpiresAt,
            status: 'connected',
            updatedAt: new Date(),
          });
        }
      } catch (_profileErr) {
        // Not fatal — username stays as placeholder
      }
    }

    return res.json({
      success: true,
      message: `Connected successfully to @${accountInfo.username}`,
      account: accountInfo,
    });
  } catch (err: any) {
    console.error('[Connect Token Error]', err?.response?.data || err.message);
    const details = err?.response?.data?.error?.message || err.message;
    return res.status(400).json({
      error: 'Failed to connect Instagram account using provided token',
      details,
    });
  }
});

/**
 * GET /api/posts
 * Paginated posts & reels with indicators of active automations.
 */
apiRouter.get('/posts', async (req: AuthRequest, res: Response) => {
  const tenant = req.tenant!;
  const igAccount = await FirestoreService.getIgAccountByTenant(tenant.id!);

  if (!igAccount || igAccount.status !== 'connected' || !igAccount.encryptedToken) {
    return res.status(400).json({ error: 'Instagram account not connected or token expired' });
  }

  const limit = req.query.limit ? parseInt(req.query.limit as string) : 18;
  const after = req.query.after as string | undefined;

  try {
    const accessToken = decryptToken(igAccount.encryptedToken);
    const mediaResult = await MetaGraphService.getAccountMedia(igAccount.igUserId, accessToken, limit, after);

    // Check which posts already have active automations
    const rulesSnap = await db.collection('rules')
      .where('tenantId', '==', tenant.id)
      .where('active', '==', true)
      .get();

    const activeMediaIds = new Set(rulesSnap.docs.map(doc => doc.data().mediaId));

    const enrichedPosts = mediaResult.data.map(item => ({
      ...item,
      hasActiveAutomation: activeMediaIds.has(item.id),
    }));

    return res.json({
      posts: enrichedPosts,
      paging: mediaResult.paging,
    });
  } catch (err: any) {
    console.error('Failed to fetch IG media:', err?.response?.data || err.message);
    return res.status(500).json({ error: 'Failed to fetch Instagram posts', details: err.message });
  }
});

/**
 * GET /api/rules
 */
apiRouter.get('/rules', async (req: AuthRequest, res: Response) => {
  const tenant = req.tenant!;
  try {
    let rules: any[] = [];
    try {
      const snap = await db.collection('rules')
        .where('tenantId', '==', tenant.id)
        .orderBy('createdAt', 'desc')
        .get();
      rules = snap.docs.map(doc => ({ id: doc.id, ...doc.data() }));
    } catch (_idxErr) {
      const snap = await db.collection('rules')
        .where('tenantId', '==', tenant.id)
        .get();
      rules = snap.docs.map(doc => ({ id: doc.id, ...doc.data() }));
      rules.sort((a, b) => {
        const timeA = a.createdAt?._seconds || 0;
        const timeB = b.createdAt?._seconds || 0;
        return timeB - timeA;
      });
    }
    return res.json({ rules });
  } catch (err: any) {
    console.error('Error fetching rules:', err.message);
    return res.status(500).json({ error: 'Failed to fetch rules', details: err.message });
  }
});

/**
 * POST /api/rules
 */
apiRouter.post('/rules', async (req: AuthRequest, res: Response) => {
  const tenant = req.tenant!;
  const igAccount = await FirestoreService.getIgAccountByTenant(tenant.id!);

  if (!igAccount || igAccount.status !== 'connected') {
    return res.status(400).json({ error: 'Instagram account is not connected' });
  }

  const {
    mediaId,
    mediaPermalink,
    thumbnail,
    keywords,
    matchType,
    publicReplies,
    step1,
    step2,
    step3,
    retryText,
    active,
  } = req.body;

  // Validation
  if (!mediaId || !keywords || !keywords.length || !step1?.text || !step2?.whatsappLink || !step3?.driveLink) {
    return res.status(400).json({ error: 'Missing required rule configuration fields' });
  }

  // URL validations
  if (!step2.whatsappLink.includes('chat.whatsapp.com')) {
    return res.status(400).json({ error: 'WhatsApp group link must be a valid chat.whatsapp.com URL' });
  }
  if (!step3.driveLink.includes('drive.google.com')) {
    return res.status(400).json({ error: 'PDF link must be a valid drive.google.com URL' });
  }

  const ruleData = {
    tenantId: tenant.id!,
    igUserId: igAccount.igUserId,
    mediaId,
    mediaPermalink: mediaPermalink || '',
    thumbnail: thumbnail || '',
    keywords: keywords.map((k: string) => k.trim()),
    matchType: matchType || 'contains',
    publicReplies: Array.isArray(publicReplies) ? publicReplies : [],
    step1: {
      text: step1.text,
      buttonLabel: step1.buttonLabel || "I'm following ✅",
    },
    step2: {
      text: step2.text,
      whatsappLink: step2.whatsappLink.trim(),
      buttonLabel: step2.buttonLabel || "I've joined ✅",
    },
    step3: {
      text: step3.text,
      driveLink: step3.driveLink.trim(),
    },
    retryText: retryText || "I can't see your follow yet! Please follow @our_account first and tap below:",
    active: active ?? true,
    counters: {
      commentsMatched: 0,
      followersConfirmed: 0,
      groupsJoined: 0,
      pdfsSent: 0,
    },
    createdAt: admin.firestore.FieldValue.serverTimestamp(),
    updatedAt: admin.firestore.FieldValue.serverTimestamp(),
  };

  const ref = await db.collection('rules').add(ruleData);
  FirestoreService.invalidateRuleCache();
  syncRecentComments().catch(() => {});
  return res.status(201).json({ id: ref.id, ...ruleData });
});

/**
 * PATCH /api/rules/:id
 */
apiRouter.patch('/rules/:id', async (req: AuthRequest, res: Response) => {
  const tenant = req.tenant!;
  const ruleRef = db.collection('rules').doc(req.params.id);
  const snap = await ruleRef.get();

  if (!snap.exists || snap.data()?.tenantId !== tenant.id) {
    return res.status(404).json({ error: 'Rule not found or unauthorized' });
  }

  const updates = { ...req.body, updatedAt: admin.firestore.FieldValue.serverTimestamp() };
  delete updates.id;
  delete updates.tenantId;
  delete updates.igUserId;

  await ruleRef.update(updates);
  FirestoreService.invalidateRuleCache();
  syncRecentComments().catch(() => {});
  const updatedSnap = await ruleRef.get();
  return res.json({ id: updatedSnap.id, ...updatedSnap.data() });
});

/**
 * DELETE /api/rules/:id
 */
apiRouter.delete('/rules/:id', async (req: AuthRequest, res: Response) => {
  const tenant = req.tenant!;
  const ruleRef = db.collection('rules').doc(req.params.id);
  const snap = await ruleRef.get();

  if (!snap.exists || snap.data()?.tenantId !== tenant.id) {
    return res.status(404).json({ error: 'Rule not found or unauthorized' });
  }

  await ruleRef.delete();
  FirestoreService.invalidateRuleCache();
  return res.json({ success: true, message: 'Rule deleted successfully' });
});

/**
 * GET /api/leads
 */
apiRouter.get('/leads', async (req: AuthRequest, res: Response) => {
  const tenant = req.tenant!;
  const { ruleId, stage, format } = req.query;

  try {
    let query: admin.firestore.Query = db.collection('leads').where('tenantId', '==', tenant.id);

    if (ruleId) {
      query = query.where('ruleId', '==', ruleId);
    }
    if (stage) {
      query = query.where('stage', '==', stage);
    }

    let leads: any[] = [];
    try {
      const snap = await query.orderBy('timestamps.commentedAt', 'desc').limit(500).get();
      leads = snap.docs.map(doc => ({ id: doc.id, ...doc.data() }));
    } catch (_idxErr) {
      const snap = await query.limit(500).get();
      leads = snap.docs.map(doc => ({ id: doc.id, ...doc.data() }));
      leads.sort((a, b) => {
        const timeA = (a.timestamps?.commentedAt as any)?._seconds || 0;
        const timeB = (b.timestamps?.commentedAt as any)?._seconds || 0;
        return timeB - timeA;
      });
    }

    // CSV export support
    if (format === 'csv') {
      const csvHeader = 'ID,Username,Comment,Stage,Follow Attempts,Commented At\n';
      const csvRows = leads.map((l: any) => {
        const date = l.timestamps?.commentedAt?.toDate ? l.timestamps.commentedAt.toDate().toISOString() : '';
        return `"${l.id}","${l.username || ''}","${(l.commentText || '').replace(/"/g, '""')}","${l.stage}","${l.followAttempts || 0}","${date}"`;
      }).join('\n');

      res.header('Content-Type', 'text/csv');
      res.attachment(`leads-${Date.now()}.csv`);
      return res.send(csvHeader + csvRows);
    }

    return res.json({ leads });
  } catch (err: any) {
    console.error('Error fetching leads:', err.message);
    return res.status(500).json({ error: 'Failed to fetch leads', details: err.message });
  }
});

/**
 * POST /api/leads/:id/send-pdf
 * Manually force-deliver the PDF (and WhatsApp invite) directly to a lead from dashboard.
 */
apiRouter.post('/leads/:id/send-pdf', async (req: AuthRequest, res: Response) => {
  const leadId = req.params.id;

  try {
    const leadRef = db.collection('leads').doc(leadId);
    const leadSnap = await leadRef.get();

    if (!leadSnap.exists) {
      return res.status(404).json({ error: 'Lead not found' });
    }

    const lead = { id: leadSnap.id, ...leadSnap.data() } as Lead;

    // Get the rule
    const rule = await FirestoreService.getRule(lead.ruleId);
    if (!rule) {
      return res.status(404).json({ error: 'Associated rule not found for this lead' });
    }

    // Get the connected IG account
    let account = await FirestoreService.getIgAccountByTenant(lead.tenantId);
    if (!account || !account.encryptedToken) {
      const snap = await db.collection('igAccounts').where('status', '==', 'connected').limit(1).get();
      if (!snap.empty) {
        account = { igUserId: snap.docs[0].id, ...snap.docs[0].data() } as any;
      }
    }

    if (!account || !account.encryptedToken) {
      return res.status(400).json({ error: 'Instagram account not connected or missing token' });
    }

    const accessToken = decryptToken(account.encryptedToken);

    // 1. Deliver PDF Button Card
    const step3Buttons: Array<{ type: 'web_url' | 'postback'; title: string; url?: string; payload?: string }> = [];
    if (rule.step3.driveLink) {
      step3Buttons.push({
        type: 'web_url',
        title: 'Download PDF 📥',
        url: rule.step3.driveLink,
      });
    }

    const pdfText = rule.step3.text || "You're all set! Here is your download link for the PDF guide. All the best for your future! 🚀";

    let sent = false;
    let errorDetail = '';

    // Attempt direct DM via IG Scoped User ID
    if (lead.igScopedUserId) {
      try {
        await MetaGraphService.sendButtonsMessage(
          account.igUserId,
          lead.igScopedUserId,
          pdfText,
          step3Buttons,
          accessToken
        );
        sent = true;
      } catch (dmErr: any) {
        console.warn('[Manual Send PDF] Direct DM failed, attempting comment private reply fallback:', dmErr?.response?.data || dmErr.message);
        errorDetail = dmErr?.response?.data?.error?.message || dmErr.message;
      }
    }

    // Fallback 1: Plain text DM with PDF link (in case button template isn't supported for this thread)
    if (!sent && lead.igScopedUserId) {
      try {
        const axios = require('axios');
        await axios.post(
          `https://graph.facebook.com/v21.0/${account.igUserId}/messages`,
          {
            recipient: { id: lead.igScopedUserId },
            message: { text: `${pdfText}\n\n📥 PDF Link: ${rule.step3.driveLink}` },
          },
          { params: { access_token: accessToken } }
        );
        sent = true;
      } catch (txtErr: any) {
        const msg = txtErr?.response?.data?.error?.message || txtErr.message;
        if (msg) errorDetail = msg;
      }
    }

    // Fallback 2: Try private reply with comment_id
    if (!sent && lead.commentId) {
      try {
        const axios = require('axios');
        await axios.post(
          `https://graph.facebook.com/v21.0/${account.igUserId}/messages`,
          {
            recipient: { comment_id: lead.commentId },
            message: {
              attachment: {
                type: 'template',
                payload: {
                  template_type: 'button',
                  text: pdfText,
                  buttons: step3Buttons.map(b => ({
                    type: 'web_url',
                    url: b.url,
                    title: b.title.slice(0, 20),
                  })),
                },
              },
            },
          },
          { params: { access_token: accessToken } }
        );
        sent = true;
      } catch (crErr: any) {
        console.error('[Manual Send PDF] Comment private reply failed:', crErr?.response?.data || crErr.message);
        const crMsg = crErr?.response?.data?.error?.message || crErr.message;
        const subcode = crErr?.response?.data?.error?.error_subcode;
        if (subcode === 2534023 || (crMsg && crMsg.includes('already has a reply'))) {
          errorDetail = `Instagram's 24-hour DM window expired (user hasn't replied in the last 24h) and this comment already received its 1 allowed private reply.`;
        } else if (crMsg) {
          errorDetail = crMsg;
        }
      }
    }

    if (!sent) {
      return res.status(400).json({
        error: `Cannot DM @${lead.username || 'user'}`,
        details: errorDetail || '24-hour Instagram messaging window expired or user restricted DMs.',
      });
    }

    // Send WhatsApp community invite right after if configured
    if (rule.step2.whatsappLink && lead.igScopedUserId) {
      setTimeout(async () => {
        try {
          const waInviteText = rule.step2.text || "🎉 Please join our VIP WhatsApp Community for more free study material, model question papers, previous year papers, and exam updates!";
          await MetaGraphService.sendButtonsMessage(
            account.igUserId,
            lead.igScopedUserId,
            waInviteText,
            [{ type: 'web_url', title: 'Join WhatsApp Group 🚀', url: rule.step2.whatsappLink }],
            accessToken
          );
        } catch (_waErr) {}
      }, 1200);
    }

    // Update lead stage in Firestore
    await leadRef.update({
      stage: 'completed',
      'timestamps.completedAt': admin.firestore.FieldValue.serverTimestamp(),
    });
    untrackActiveLead(leadId);

    await FirestoreService.incrementRuleCounter(lead.ruleId, 'pdfsSent');
    await logActivity({
      tenantId: lead.tenantId,
      level: 'success',
      category: 'pdf',
      message: `Manual "Send PDF Directly" succeeded for @${lead.username || 'user'}`,
      meta: { leadId, ruleId: lead.ruleId },
    });

    return res.json({
      success: true,
      message: `PDF delivered successfully to @${lead.username || 'user'}!`,
    });
  } catch (err: any) {
    console.error('Manual Send PDF Error:', err);
    return res.status(500).json({ error: 'Internal server error while sending PDF', details: err.message });
  }
});

/**
 * GET /api/logs
 * Returns live Redis activity logs, Firestore errorLogs for the tenant, BullMQ queue health, and failed jobs.
 */
apiRouter.get('/logs', async (req: AuthRequest, res: Response) => {
  const tenant = req.tenant!;

  try {
    // 1. Live Redis activity logs (0 Firestore reads)
    const activityLogs = await getActivityLogs(tenant.role === 'admin' ? undefined : tenant.id, 100);

    // 2. Persistent Firestore errorLogs
    let errorLogs: any[] = [];
    try {
      let query: admin.firestore.Query = db.collection('errorLogs');
      if (tenant.role !== 'admin') {
        query = query.where('tenantId', '==', tenant.id);
      }
      try {
        const snap = await query.orderBy('time', 'desc').limit(50).get();
        errorLogs = snap.docs.map((doc) => ({ id: doc.id, ...doc.data() }));
      } catch (_idxErr) {
        const snap = await query.limit(50).get();
        errorLogs = snap.docs.map((doc) => ({ id: doc.id, ...doc.data() }));
        errorLogs.sort((a, b) => ((b.time?._seconds || 0) - (a.time?._seconds || 0)));
      }
    } catch (err: any) {
      console.warn('[Logs API] Firestore errorLogs warning:', err.message);
    }

    // 3. BullMQ Queue Counts & Failed Jobs
    const [commentCounts, buttonCounts, failedComments, failedButtons] = await Promise.all([
      commentQueue.getJobCounts('wait', 'active', 'completed', 'failed', 'delayed'),
      buttonQueue.getJobCounts('wait', 'active', 'completed', 'failed', 'delayed'),
      commentQueue.getFailed(0, 20),
      buttonQueue.getFailed(0, 20),
    ]);

    const formatJob = (job: any, queueName: string) => ({
      id: job.id,
      queue: queueName,
      failedReason: job.failedReason || 'Unknown failure',
      data: job.data,
      attemptsMade: job.attemptsMade,
      timestamp: job.timestamp ? new Date(job.timestamp).toISOString() : null,
    });

    const failedJobs = [
      ...failedComments.map((j) => formatJob(j, 'comments')),
      ...failedButtons.map((j) => formatJob(j, 'buttons')),
    ].sort((a, b) => (b.timestamp || '').localeCompare(a.timestamp || ''));

    return res.json({
      activityLogs,
      errorLogs,
      queues: {
        comments: commentCounts,
        buttons: buttonCounts,
      },
      failedJobs,
      system: {
        redisStatus: redisConnection.status,
        uptimeSeconds: Math.floor(process.uptime()),
        memoryMb: Math.round(process.memoryUsage().rss / 1024 / 1024),
      },
    });
  } catch (err: any) {
    console.error('[Logs API] Error:', err);
    return res.status(500).json({ error: 'Failed to load monitoring logs', details: err.message });
  }
});

/**
 * POST /api/logs/scan-comments
 * Manually triggers missed-comment safety net scan immediately.
 */
apiRouter.post('/logs/scan-comments', async (req: AuthRequest, res: Response) => {
  try {
    const queuedCount = await syncRecentComments();
    return res.json({
      success: true,
      queuedCount,
      message:
        queuedCount > 0
          ? `Found and queued ${queuedCount} missed comment(s) for processing!`
          : 'Scan complete — all recent keyword comments are already processed.',
    });
  } catch (err: any) {
    return res.status(500).json({ error: 'Comment scan failed', details: err.message });
  }
});

/**
 * POST /api/logs/retry-failed
 * Retries all failed BullMQ jobs across comment & button queues.
 */
apiRouter.post('/logs/retry-failed', async (_req: AuthRequest, res: Response) => {
  try {
    const [failedComments, failedButtons] = await Promise.all([
      commentQueue.getFailed(0, 50),
      buttonQueue.getFailed(0, 50),
    ]);
    let retried = 0;
    for (const job of [...failedComments, ...failedButtons]) {
      await job.retry();
      retried++;
    }
    return res.json({ success: true, retried, message: `Re-queued ${retried} failed job(s).` });
  } catch (err: any) {
    return res.status(500).json({ error: 'Failed to retry jobs', details: err.message });
  }
});

/**
 * POST /api/logs/clear-failed
 * Clears old failed BullMQ jobs from the queues.
 */
apiRouter.post('/logs/clear-failed', async (_req: AuthRequest, res: Response) => {
  try {
    await Promise.all([
      commentQueue.clean(0, 100, 'failed'),
      buttonQueue.clean(0, 100, 'failed'),
    ]);
    return res.json({ success: true, message: 'Cleared failed queue history.' });
  } catch (err: any) {
    return res.status(500).json({ error: 'Failed to clear jobs', details: err.message });
  }
});

/**
 * GET /api/admin/tenants (Admin role only)
 */
apiRouter.get('/admin/tenants', async (req: AuthRequest, res: Response) => {
  if (req.tenant?.role !== 'admin') {
    return res.status(403).json({ error: 'Admin access required' });
  }

  const tenantsSnap = await db.collection('tenants').orderBy('createdAt', 'desc').get();
  const tenants = tenantsSnap.docs.map(doc => ({ id: doc.id, ...doc.data() }));

  const accountsSnap = await db.collection('igAccounts').get();
  const accountsByTenant: Record<string, any> = {};
  accountsSnap.docs.forEach(doc => {
    const d = doc.data();
    accountsByTenant[d.tenantId] = {
      username: d.username,
      status: d.status,
      tokenExpiresAt: d.tokenExpiresAt,
    };
  });

  const errorsSnap = await db.collection('errorLogs').orderBy('time', 'desc').limit(50).get();
  const errorLogs = errorsSnap.docs.map(doc => ({ id: doc.id, ...doc.data() }));

  return res.json({
    tenants: tenants.map((t: any) => ({
      ...t,
      instagram: accountsByTenant[t.id] || null,
    })),
    errorLogs,
  });
});

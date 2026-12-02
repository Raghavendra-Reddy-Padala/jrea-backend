import { db } from '../config/firebase';
import admin from 'firebase-admin';
import { redisConnection } from '../config/redis';

export interface Tenant {
  id?: string;
  ownerUid: string;
  name: string;
  email: string;
  role: 'admin' | 'client';
  createdAt: FirebaseFirestore.Timestamp | Date | admin.firestore.FieldValue;
}

export interface IgAccount {
  igUserId: string;
  tenantId: string;
  username: string;
  profilePic?: string;
  encryptedToken: string;
  tokenExpiresAt: FirebaseFirestore.Timestamp | Date;
  status: 'connected' | 'token_expiring' | 'disconnected';
  updatedAt: FirebaseFirestore.Timestamp | Date | admin.firestore.FieldValue;
}

export interface AutomationRule {
  id?: string;
  tenantId: string;
  igUserId: string;
  mediaId: string;
  mediaPermalink?: string;
  thumbnail?: string;
  keywords: string[];
  matchType: 'contains' | 'exact_word' | 'exact_phrase';
  publicReplies: string[];
  step1: {
    text: string;
    buttonLabel: string;
  };
  step2: {
    text: string;
    whatsappLink: string;
    buttonLabel: string;
  };
  step3: {
    text: string;
    driveLink: string;
  };
  retryText: string;
  active: boolean;
  counters: {
    commentsMatched: number;
    followersConfirmed: number;
    groupsJoined: number;
    pdfsSent: number;
  };
  createdAt: FirebaseFirestore.Timestamp | Date | admin.firestore.FieldValue;
  updatedAt: FirebaseFirestore.Timestamp | Date | admin.firestore.FieldValue;
}

export interface Lead {
  id?: string;
  tenantId: string;
  ruleId: string;
  igScopedUserId: string;
  username?: string;
  commentId: string;
  commentText: string;
  stage: 'commented' | 'follow_prompt_sent' | 'follow_confirmed' | 'whatsapp_sent' | 'completed' | 'abandoned';
  followAttempts: number;
  timestamps: {
    commentedAt: FirebaseFirestore.Timestamp | Date | admin.firestore.FieldValue;
    followPromptSentAt?: FirebaseFirestore.Timestamp | Date | admin.firestore.FieldValue;
    followConfirmedAt?: FirebaseFirestore.Timestamp | Date | admin.firestore.FieldValue;
    whatsappSentAt?: FirebaseFirestore.Timestamp | Date | admin.firestore.FieldValue;
    completedAt?: FirebaseFirestore.Timestamp | Date | admin.firestore.FieldValue;
    abandonedAt?: FirebaseFirestore.Timestamp | Date | admin.firestore.FieldValue;
  };
}

// In-memory TTL caches to keep Firestore reads near-zero on free tier
let cachedConnectedAccount: { value: IgAccount | null; expiresAt: number } | null = null;
const ruleCache = new Map<string, { value: AutomationRule | null; expiresAt: number }>();
let activeRulesCache: { value: AutomationRule[]; expiresAt: number } | null = null;
const processedCommentsMemCache = new Set<string>();

export const FirestoreService = {
  invalidateAccountCache() {
    cachedConnectedAccount = null;
  },

  invalidateRuleCache() {
    ruleCache.clear();
    activeRulesCache = null;
  },

  async getConnectedIgAccountCached(): Promise<IgAccount | null> {
    const now = Date.now();
    if (cachedConnectedAccount && cachedConnectedAccount.expiresAt > now) {
      return cachedConnectedAccount.value;
    }
    const snap = await db.collection('igAccounts').where('status', '==', 'connected').limit(1).get();
    const value = snap.empty ? null : ({ igUserId: snap.docs[0].id, ...snap.docs[0].data() } as IgAccount);
    cachedConnectedAccount = { value, expiresAt: now + 5 * 60 * 1000 }; // 5-minute TTL
    return value;
  },

  async getAllActiveRulesCached(): Promise<AutomationRule[]> {
    const now = Date.now();
    if (activeRulesCache && activeRulesCache.expiresAt > now) {
      return activeRulesCache.value;
    }
    const snap = await db.collection('rules').where('active', '==', true).get();
    const list = snap.docs.map(doc => ({ id: doc.id, ...doc.data() }) as AutomationRule);
    activeRulesCache = { value: list, expiresAt: now + 2 * 60 * 1000 }; // 2-minute TTL
    for (const r of list) {
      if (r.id) ruleCache.set(r.id, { value: r, expiresAt: now + 2 * 60 * 1000 });
    }
    return list;
  },
  // Tenant operations
  async getTenant(tenantId: string) {
    const snap = await db.collection('tenants').doc(tenantId).get();
    return snap.exists ? { id: snap.id, ...snap.data() } as Tenant : null;
  },

  async getTenantByUid(uid: string) {
    const snap = await db.collection('tenants').where('ownerUid', '==', uid).limit(1).get();
    if (snap.empty) return null;
    return { id: snap.docs[0].id, ...snap.docs[0].data() } as Tenant;
  },

  async upsertTenant(uid: string, email: string, name: string) {
    const existing = await this.getTenantByUid(uid);
    if (existing) return existing;
    const ref = await db.collection('tenants').add({
      ownerUid: uid,
      email,
      name,
      role: 'client',
      createdAt: admin.firestore.FieldValue.serverTimestamp(),
    });
    return { id: ref.id, ownerUid: uid, email, name, role: 'client' } as Tenant;
  },

  // IG Accounts
  async getIgAccountByTenant(tenantId: string) {
    const snap = await db.collection('igAccounts').where('tenantId', '==', tenantId).limit(1).get();
    if (snap.empty) return null;
    return { igUserId: snap.docs[0].id, ...snap.docs[0].data() } as IgAccount;
  },

  async getIgAccount(igUserId: string) {
    const snap = await db.collection('igAccounts').doc(igUserId).get();
    return snap.exists ? { igUserId: snap.id, ...snap.data() } as IgAccount : null;
  },

  async saveIgAccount(data: IgAccount) {
    await db.collection('igAccounts').doc(data.igUserId).set({
      ...data,
      updatedAt: admin.firestore.FieldValue.serverTimestamp(),
    }, { merge: true });
    this.invalidateAccountCache();
  },

  async disconnectIgAccount(tenantId: string) {
    const account = await this.getIgAccountByTenant(tenantId);
    if (!account) return;
    await db.collection('igAccounts').doc(account.igUserId).update({
      status: 'disconnected',
      encryptedToken: '',
      updatedAt: admin.firestore.FieldValue.serverTimestamp(),
    });
    // Turn off rules
    const rulesSnap = await db.collection('rules').where('tenantId', '==', tenantId).get();
    const batch = db.batch();
    rulesSnap.docs.forEach(doc => {
      batch.update(doc.ref, { active: false });
    });
    await batch.commit();
    this.invalidateAccountCache();
    this.invalidateRuleCache();
  },

  // Deduplication check (L1 Memory + L2 Redis + L3 Firestore)
  async hasCommentBeenSeenFast(commentId: string): Promise<boolean> {
    if (processedCommentsMemCache.has(commentId)) return true;
    try {
      const val = await redisConnection.get(`processed_comment:${commentId}`);
      if (val) {
        processedCommentsMemCache.add(commentId);
        return true;
      }
    } catch (_e) {}
    return false;
  },

  async isCommentProcessed(commentId: string): Promise<boolean> {
    if (processedCommentsMemCache.has(commentId)) return true;
    try {
      const redisVal = await redisConnection.get(`processed_comment:${commentId}`);
      if (redisVal) {
        processedCommentsMemCache.add(commentId);
        return true;
      }
    } catch (_e) {}

    const ref = db.collection('processedComments').doc(commentId);
    const doc = await ref.get();
    if (doc.exists) {
      processedCommentsMemCache.add(commentId);
      try {
        await redisConnection.set(`processed_comment:${commentId}`, '1', 'EX', 14 * 24 * 3600);
      } catch (_e) {}
      return true;
    }

    return false;
  },

  async markCommentProcessed(commentId: string): Promise<void> {
    processedCommentsMemCache.add(commentId);
    try {
      await redisConnection.set(`processed_comment:${commentId}`, '1', 'EX', 14 * 24 * 3600);
    } catch (_e) {}
    try {
      await db.collection('processedComments').doc(commentId).set({
        processedAt: admin.firestore.FieldValue.serverTimestamp(),
      });
    } catch (_e) {}
  },

  // Rules
  async getRulesByMedia(mediaId: string): Promise<AutomationRule[]> {
    const allActive = await this.getAllActiveRulesCached();
    return allActive.filter(r => r.mediaId === mediaId);
  },

  async getRule(ruleId: string): Promise<AutomationRule | null> {
    const now = Date.now();
    const cached = ruleCache.get(ruleId);
    if (cached && cached.expiresAt > now) {
      return cached.value;
    }
    const snap = await db.collection('rules').doc(ruleId).get();
    const value = snap.exists ? ({ id: snap.id, ...snap.data() } as AutomationRule) : null;
    ruleCache.set(ruleId, { value, expiresAt: now + 2 * 60 * 1000 });
    return value;
  },

  async incrementRuleCounter(ruleId: string, counterKey: 'commentsMatched' | 'followersConfirmed' | 'groupsJoined' | 'pdfsSent') {
    await db.collection('rules').doc(ruleId).update({
      [`counters.${counterKey}`]: admin.firestore.FieldValue.increment(1),
    });
  },

  // Leads
  async getLeadByComment(commentId: string): Promise<Lead | null> {
    const snap = await db.collection('leads').where('commentId', '==', commentId).limit(1).get();
    return snap.empty ? null : ({ id: snap.docs[0].id, ...snap.docs[0].data() } as Lead);
  },

  async getLeadByUserAndRule(ruleId: string, igScopedUserId: string): Promise<Lead | null> {
    try {
      const snap = await db.collection('leads')
        .where('ruleId', '==', ruleId)
        .where('igScopedUserId', '==', igScopedUserId)
        .limit(1)
        .get();
      if (!snap.empty) {
        return { id: snap.docs[0].id, ...snap.docs[0].data() } as Lead;
      }
    } catch (_err) {
      // In case composite query throws, fallback to single field lookup
    }

    try {
      const snap = await db.collection('leads')
        .where('igScopedUserId', '==', igScopedUserId)
        .get();
      const match = snap.docs.find(d => d.data().ruleId === ruleId) || snap.docs[0];
      return match ? ({ id: match.id, ...match.data() } as Lead) : null;
    } catch (err: any) {
      console.error('getLeadByUserAndRule error:', err.message);
      return null;
    }
  },

  async saveLead(lead: Lead): Promise<string> {
    if (lead.id) {
      const { id, ...rest } = lead;
      await db.collection('leads').doc(id).set(rest, { merge: true });
      return id;
    }
    const ref = await db.collection('leads').add(lead);
    return ref.id;
  },

  // Error logging
  async logError(tenantId: string | null, type: string, message: string, payloadSummary?: any) {
    try {
      await db.collection('errorLogs').add({
        tenantId: tenantId || 'unknown',
        type,
        message,
        payloadSummary: payloadSummary || {},
        time: admin.firestore.FieldValue.serverTimestamp(),
      });
    } catch (e) {
      console.error('Failed to log error to Firestore:', e);
    }
  }
};

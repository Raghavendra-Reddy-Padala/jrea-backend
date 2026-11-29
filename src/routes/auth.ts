import { Router, Request, Response } from 'express';
import { MetaGraphService } from '../services/metaGraph';
import { FirestoreService } from '../services/firestore';
import { encryptToken } from '../utils/crypto';
import admin from 'firebase-admin';

export const authRouter = Router();

function getRedirectUri(req: Request): string {
  const host = req.get('host') || 'localhost:1616';
  if (host.includes('localhost') || host.includes('127.0.0.1')) {
    return `http://${host}/auth/instagram/callback`;
  }
  const base = process.env.BACKEND_BASE_URL || `https://${host}`;
  return `${base.replace(/\/$/, '')}/auth/instagram/callback`;
}

function getFrontendUrl(req: Request): string {
  const host = req.get('host') || '';
  if (host.includes('localhost') || host.includes('127.0.0.1')) {
    return process.env.FRONTEND_DEV_URL || 'http://localhost:5173';
  }
  return (process.env.FRONTEND_URL || 'https://jreaautomationn.globalmeridiantutors.com').replace(/\/$/, '');
}

/**
 * Initiates Instagram OAuth flow for tenant.
 * Expects ?tenantId=... in query.
 */
authRouter.get('/instagram/login', (req: Request, res: Response) => {
  const tenantId = req.query.tenantId as string;
  if (!tenantId) {
    return res.status(400).send('Missing tenantId query parameter');
  }

  const appId = process.env.META_APP_ID;
  const configId = process.env.META_CONFIG_ID || '3627799250730647';
  const redirectUri = getRedirectUri(req);
  const scopes = [
    'instagram_basic',
    'instagram_manage_comments',
    'instagram_manage_messages',
    'pages_show_list',
    'pages_read_engagement'
  ].join(',');

  // Pass tenantId as state to safely correlate callback
  const state = encodeURIComponent(JSON.stringify({ tenantId }));

  let authUrl = `https://www.facebook.com/v21.0/dialog/oauth?client_id=${appId}&redirect_uri=${encodeURIComponent(
    redirectUri
  )}&response_type=code&state=${state}`;

  if (configId) {
    authUrl += `&config_id=${configId}`;
  } else {
    authUrl += `&scope=${encodeURIComponent(scopes)}`;
  }

  return res.redirect(authUrl);
});

/**
 * Meta OAuth Callback endpoint.
 */
authRouter.get('/instagram/callback', async (req: Request, res: Response) => {
  const code = req.query.code as string;
  const stateStr = req.query.state as string;
  const frontendUrl = getFrontendUrl(req);

  if (!code || !stateStr) {
    return res.redirect(`${frontendUrl}/connect?error=missing_code_or_state`);
  }

  try {
    const { tenantId } = JSON.parse(decodeURIComponent(stateStr));
    const redirectUri = getRedirectUri(req);

    // 1. Exchange code for short-lived token
    const shortToken = await MetaGraphService.exchangeCodeForToken(code, redirectUri);

    // 2. Exchange for 60-day long-lived token
    const { token: longToken, expiresIn } = await MetaGraphService.getLongLivedToken(shortToken);

    // 3. Retrieve Instagram Business Account Profile
    const accountInfo = await MetaGraphService.getConnectedInstagramAccount(longToken);

    // 4. Encrypt token with AES-256-GCM
    const encryptedToken = encryptToken(longToken);

    const tokenExpiresAt = new Date(Date.now() + expiresIn * 1000);

    // 5. Store in Firestore igAccounts
    await FirestoreService.saveIgAccount({
      igUserId: accountInfo.igUserId,
      tenantId,
      username: accountInfo.username,
      profilePic: accountInfo.profilePic,
      encryptedToken,
      tokenExpiresAt,
      status: 'connected',
      updatedAt: new Date(),
    });

    return res.redirect(`${frontendUrl}/connect?status=connected&username=${encodeURIComponent(accountInfo.username)}`);
  } catch (err: any) {
    console.error('[OAuth Callback Error]', err?.response?.data || err.message);
    return res.redirect(`${frontendUrl}/connect?error=${encodeURIComponent(err.message || 'connection_failed')}`);
  }
});

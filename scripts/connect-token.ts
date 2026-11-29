import dotenv from 'dotenv';
import path from 'path';
dotenv.config({ path: path.resolve(__dirname, '../.env') });

import { MetaGraphService } from '../src/services/metaGraph';
import { FirestoreService } from '../src/services/firestore';
import { encryptToken } from '../src/utils/crypto';
import { db } from '../src/config/firebase';

async function main() {
  console.log('Connecting Instagram account via developer token...');

  // Token might be passed via argument or from the env
  let token = process.argv[2] || process.env.META_TESTER_TOKEN || process.env.META_WEBHOOK_VERIFY_TOKEN;

  if (!token || !token.startsWith('EAA')) {
    console.error('Error: No valid Meta User Access Token found (must start with EAA...)');
    console.log('Usage: npx ts-node scripts/connect-token.ts <ACCESS_TOKEN>');
    process.exit(1);
  }

  try {
    console.log('Fetching Instagram account from Meta Graph API...');
    const accountInfo = await MetaGraphService.getConnectedInstagramAccount(token, '17841461179427599');
    console.log(`Found Instagram Account: @${accountInfo.username} (ID: ${accountInfo.igUserId})`);

    // Get the first tenant or find tenant by email
    const tenantsSnap = await db.collection('tenants').get();
    let tenantId = '';

    if (!tenantsSnap.empty) {
      tenantId = tenantsSnap.docs[0].id;
      const tenantData = tenantsSnap.docs[0].data();
      console.log(`Attaching to tenant: ${tenantData.email} (${tenantId})`);
    } else {
      // Create a default tenant if none exists
      console.log('Creating default tenant in Firestore...');
      const tenantRef = await db.collection('tenants').add({
        email: 'raghavareddy696969@gmail.com',
        name: 'Raghava Reddy',
        role: 'client',
        createdAt: new Date(),
      });
      tenantId = tenantRef.id;
    }

    const encryptedToken = encryptToken(token);
    const tokenExpiresAt = new Date(Date.now() + 60 * 24 * 3600 * 1000);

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

    console.log(`SUCCESS! Instagram account @${accountInfo.username} is now connected in Firestore!`);
    console.log('You can now open the dashboard and view your posts and reels at /posts');
  } catch (err: any) {
    console.error('Connection failed:', err?.response?.data || err.message);
  }
}

main().catch(console.error);

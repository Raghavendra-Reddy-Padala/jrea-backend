import axios from 'axios';

const GRAPH_BASE = 'https://graph.facebook.com/v21.0';

export interface MetaTokenResponse {
  access_token: string;
  token_type: string;
  expires_in?: number;
}

export interface IgMediaItem {
  id: string;
  caption?: string;
  media_type: 'IMAGE' | 'VIDEO' | 'CAROUSEL_ALBUM';
  media_url?: string;
  thumbnail_url?: string;
  permalink: string;
  timestamp: string;
}

export const MetaGraphService = {
  /**
   * Exchanges authorization code for a short-lived access token.
   */
  async exchangeCodeForToken(code: string, redirectUri: string): Promise<string> {
    const appId = process.env.META_APP_ID;
    const appSecret = process.env.META_APP_SECRET;

    const res = await axios.get<MetaTokenResponse>(`${GRAPH_BASE}/oauth/access_token`, {
      params: {
        client_id: appId,
        client_secret: appSecret,
        redirect_uri: redirectUri,
        code,
      },
    });

    return res.data.access_token;
  },

  /**
   * Exchanges a short-lived token for a 60-day long-lived User access token.
   */
  async getLongLivedToken(shortLivedToken: string): Promise<{ token: string; expiresIn: number }> {
    const appId = process.env.META_APP_ID;
    const appSecret = process.env.META_APP_SECRET;

    const res = await axios.get<MetaTokenResponse>(`${GRAPH_BASE}/oauth/access_token`, {
      params: {
        grant_type: 'fb_exchange_token',
        client_id: appId,
        client_secret: appSecret,
        fb_exchange_token: shortLivedToken,
      },
    });

    return {
      token: res.data.access_token,
      expiresIn: res.data.expires_in || 60 * 24 * 3600, // Default 60 days
    };
  },

  /**
   * Finds the connected Instagram Business/Creator Account and basic profile.
   */
  async getConnectedInstagramAccount(accessToken: string, preferredIgUserId?: string): Promise<{
    igUserId: string;
    username: string;
    profilePic?: string;
  }> {
    // 0. If a preferred IG User ID is provided, test it directly first
    if (preferredIgUserId) {
      try {
        const res = await axios.get(`${GRAPH_BASE}/${preferredIgUserId}`, {
          params: {
            access_token: accessToken,
            fields: 'id,username,profile_picture_url',
          },
        });
        if (res.data?.id && res.data?.username) {
          return {
            igUserId: String(res.data.id),
            username: res.data.username,
            profilePic: res.data.profile_picture_url,
          };
        }
      } catch (err: any) {
        console.warn(`[MetaGraph] Preferred IG user ${preferredIgUserId} lookup failed:`, err?.response?.data || err.message);
      }
    }

    // 1. Try Facebook Pages managed by user (for Facebook-linked IG Business Accounts)
    try {
      const pagesRes = await axios.get(`${GRAPH_BASE}/me/accounts`, {
        params: {
          access_token: accessToken,
          fields: 'id,name,instagram_business_account{id,username,profile_picture_url}',
        },
      });

      const pages = pagesRes.data?.data || [];
      for (const page of pages) {
        if (page.instagram_business_account) {
          return {
            igUserId: page.instagram_business_account.id,
            username: page.instagram_business_account.username,
            profilePic: page.instagram_business_account.profile_picture_url,
          };
        }
      }
    } catch (err: any) {
      // Continue to next resolution strategy
    }

    // 2. Direct Graph API /me endpoint (Facebook user token with IG linked)
    try {
      const igMeRes = await axios.get(`${GRAPH_BASE}/me`, {
        params: {
          access_token: accessToken,
          fields: 'id,username,profile_picture_url',
        },
      });
      if (igMeRes.data && igMeRes.data.id && igMeRes.data.username) {
        return {
          igUserId: igMeRes.data.id,
          username: igMeRes.data.username,
          profilePic: igMeRes.data.profile_picture_url,
        };
      }
    } catch (err: any) {
      // Continue to Instagram Graph API
    }

    // 3. Instagram Basic / Unified Login Graph API endpoint (graph.instagram.com)
    // This is the token type generated from "Generate token" in Meta App console step 2
    try {
      const igDirectRes = await axios.get('https://graph.instagram.com/v21.0/me', {
        params: {
          access_token: accessToken,
          fields: 'id,username,account_type,profile_picture_url,name',
        },
      });
      if (igDirectRes.data && igDirectRes.data.id) {
        // For Instagram API tokens, the ig user id is returned directly
        return {
          igUserId: igDirectRes.data.id,
          username: igDirectRes.data.username || igDirectRes.data.name || 'instagram_user',
          profilePic: igDirectRes.data.profile_picture_url,
        };
      }
    } catch (err: any) {
      // Fall through to next attempt
    }

    // 4. Try graph.instagram.com/me without version prefix (older token format)
    try {
      const igNoVersionRes = await axios.get('https://graph.instagram.com/me', {
        params: {
          access_token: accessToken,
          fields: 'id,username,name,profile_picture_url',
        },
      });
      if (igNoVersionRes.data && igNoVersionRes.data.id) {
        return {
          igUserId: igNoVersionRes.data.id,
          username: igNoVersionRes.data.username || igNoVersionRes.data.name || 'instagram_user',
          profilePic: igNoVersionRes.data.profile_picture_url,
        };
      }
    } catch (err: any) {
      // Fall through to debug_token approach
    }

    // 5. BEST FALLBACK for Meta "Generate token" (Step 2) tokens:
    // Use debug_token with app credentials to collect candidate IDs,
    // including granular_scopes target_ids, and test each candidate.
    try {
      const appId = process.env.META_APP_ID;
      const appSecret = process.env.META_APP_SECRET;
      const candidateIds: string[] = [];

      try {
        const debugRes = await axios.get(`${GRAPH_BASE}/debug_token`, {
          params: {
            input_token: accessToken,
            access_token: `${appId}|${appSecret}`,
          },
        });
        const data = debugRes.data?.data;
        if (data?.user_id) {
          candidateIds.push(String(data.user_id));
        }
        if (Array.isArray(data?.granular_scopes)) {
          for (const scopeObj of data.granular_scopes) {
            if (Array.isArray(scopeObj.target_ids)) {
              for (const tid of scopeObj.target_ids) {
                const sTid = String(tid);
                if (sTid && !candidateIds.includes(sTid)) {
                  candidateIds.push(sTid);
                }
              }
            }
          }
        }
      } catch (debugErr: any) {
        console.warn('[MetaGraph] debug_token warning:', debugErr?.response?.data || debugErr.message);
      }

      // Add known tester IG account ID (from Step 2 of Meta App console)
      const knownTesterId = '17841461179427599';
      if (!candidateIds.includes(knownTesterId)) {
        candidateIds.push(knownTesterId);
      }

      console.log('[MetaGraph] Testing candidate Instagram IDs:', candidateIds);

      for (const cid of candidateIds) {
        try {
          const profileRes = await axios.get(`${GRAPH_BASE}/${cid}`, {
            params: {
              access_token: accessToken,
              fields: 'id,username,profile_picture_url',
            },
          });
          if (profileRes.data?.id && profileRes.data?.username) {
            console.log(`[MetaGraph] Successfully resolved IG account: @${profileRes.data.username} (${profileRes.data.id})`);
            return {
              igUserId: String(profileRes.data.id),
              username: profileRes.data.username,
              profilePic: profileRes.data.profile_picture_url,
            };
          }
        } catch (_cidErr: any) {
          // If profile_picture_url failed, try id,username
          try {
            const basicRes = await axios.get(`${GRAPH_BASE}/${cid}`, {
              params: {
                access_token: accessToken,
                fields: 'id,username',
              },
            });
            if (basicRes.data?.id && basicRes.data?.username) {
              console.log(`[MetaGraph] Successfully resolved IG account (basic): @${basicRes.data.username} (${basicRes.data.id})`);
              return {
                igUserId: String(basicRes.data.id),
                username: basicRes.data.username,
                profilePic: undefined,
              };
            }
          } catch (_basicErr) {
            // Not this candidate
          }
        }
      }
    } catch (err: any) {
      console.error('[MetaGraph] Strategy 5 error:', err?.response?.data || err.message);
    }

    throw new Error('Could not resolve Instagram account from this token. Make sure you are using the token from "Generate token" next to your @jrexcellenceacademy account in the Meta App console (Step 2: Generate access tokens).');
  },

  /**
   * Fetches paginated posts and reels for the connected account.
   */
  async getAccountMedia(igUserId: string, accessToken: string, limit: number = 24, after?: string): Promise<{
    data: IgMediaItem[];
    paging?: { cursors?: { after?: string; before?: string }; next?: string };
  }> {
    const params: any = {
      access_token: accessToken,
      fields: 'id,caption,media_type,media_url,thumbnail_url,permalink,timestamp',
      limit,
    };
    if (after) params.after = after;

    // Try graph.facebook.com/{igUserId}/media first
    try {
      const res = await axios.get(`${GRAPH_BASE}/${igUserId}/media`, { params });
      return res.data;
    } catch (err: any) {
      // For Instagram Login tokens, use graph.instagram.com/me/media
      try {
        const fallbackRes = await axios.get('https://graph.instagram.com/v21.0/me/media', { params });
        return fallbackRes.data;
      } catch (fallbackErr: any) {
        const fbMsg = err?.response?.data?.error?.message;
        const igMsg = fallbackErr?.response?.data?.error?.message;
        throw new Error(fbMsg || igMsg || err.message);
      }
    }
  },

  /**
   * Checks whether the user follows the business account.
   * Uses Instagram's is_user_follow_business user profile field.
   */
  async checkUserFollowsBusiness(igScopedUserId: string, accessToken: string): Promise<boolean> {
    try {
      const res = await axios.get(`${GRAPH_BASE}/${igScopedUserId}`, {
        params: {
          access_token: accessToken,
          fields: 'is_user_follow_business',
        },
      });

      if (typeof res.data.is_user_follow_business === 'boolean') {
        return res.data.is_user_follow_business;
      }
      return false;
    } catch (err: any) {
      console.warn(`[Follow Check] API field unavailable for ${igScopedUserId}:`, err?.response?.data?.error?.message || err.message);
      return false;
    }
  },

  /**
   * Sends a structured message with up to 3 interactive card buttons (web_url and/or postback).
   * Displays clean, rounded button boxes inside the message bubble with no raw URLs.
   */
  async sendButtonsMessage(
    igUserId: string,
    igScopedUserId: string,
    messageText: string,
    buttons: Array<{ type: 'web_url' | 'postback'; title: string; url?: string; payload?: string }>,
    accessToken: string
  ): Promise<any> {
    const formattedButtons = buttons.slice(0, 3).map(b => {
      if (b.type === 'web_url') {
        return {
          type: 'web_url',
          title: b.title.slice(0, 20),
          url: b.url || 'https://www.instagram.com/',
        };
      }
      return {
        type: 'postback',
        title: b.title.slice(0, 20),
        payload: b.payload || '',
      };
    });

    const payload = {
      recipient: { id: igScopedUserId },
      message: {
        attachment: {
          type: 'template',
          payload: {
            template_type: 'button',
            text: messageText,
            buttons: formattedButtons,
          },
        },
      },
    };

    try {
      const res = await axios.post(`${GRAPH_BASE}/${igUserId}/messages`, payload, {
        params: { access_token: accessToken },
      });
      console.log(`[MetaGraph] ✅ Sent button template (${buttons.map(b => b.title).join(', ')}) to ${igScopedUserId}`);
      return res.data;
    } catch (err: any) {
      console.error(`[MetaGraph] Failed to send button template:`, err?.response?.data || err.message);
      throw err;
    }
  },

  /**
   * Posts an optional public reply under the comment.
   */
  async postPublicReply(commentId: string, message: string, accessToken: string): Promise<void> {
    await axios.post(
      `${GRAPH_BASE}/${commentId}/replies`,
      { message },
      { params: { access_token: accessToken } }
    );
  },

  /**
   * Sends the Step 1 Private Reply to a comment.
   *
   * Tries button template first (shows as @learnwithtanvi style: Visit Profile card + I'm following card).
   * Button template postback fires messaging_postbacks webhook when tapped.
   * Falls back to quick_reply if button template is rejected by the API.
   */
  async sendPrivateReplyWithQuickReply(
    igUserId: string,
    commentId: string,
    messageText: string,
    buttonTitle: string,
    payloadString: string,
    accessToken: string,
    visitProfileUrl?: string
  ): Promise<any> {
    const profileUrl = visitProfileUrl || `https://www.instagram.com/`;

    // 1. Try button template (renders as separate button cards like @learnwithtanvi)
    // "Visit Profile" (web_url) + "I'm following ✅" (postback)
    try {
      const templatePayload = {
        recipient: { comment_id: commentId },
        message: {
          attachment: {
            type: 'template',
            payload: {
              template_type: 'button',
              text: messageText,
              buttons: [
                {
                  type: 'web_url',
                  url: profileUrl,
                  title: 'Visit Profile',
                },
                {
                  type: 'postback',
                  title: buttonTitle.slice(0, 20),
                  payload: payloadString,
                },
              ],
            },
          },
        },
      };

      const res = await axios.post(`${GRAPH_BASE}/${igUserId}/messages`, templatePayload, {
        params: { access_token: accessToken },
      });
      console.log('[MetaGraph] ✅ Sent button template (Visit Profile + postback I\'m following)');
      return res.data;
    } catch (templateErr: any) {
      const templateErrMsg = templateErr?.response?.data?.error?.message || templateErr.message;
      console.warn('[MetaGraph] Button template failed:', templateErrMsg, '— falling back to quick_reply');

      // 2. Fallback: quick_reply (shows as tappable bubble, fires messages webhook)
      const qrPayload = {
        recipient: { comment_id: commentId },
        message: {
          text: `${messageText}\n\n👉 Visit Profile: ${profileUrl}`,
          quick_replies: [
            {
              content_type: 'text',
              title: buttonTitle.slice(0, 20),
              payload: payloadString,
            },
          ],
        },
      };

      try {
        const res = await axios.post(`${GRAPH_BASE}/${igUserId}/messages`, qrPayload, {
          params: { access_token: accessToken },
        });
        console.log('[MetaGraph] ✅ Sent quick_reply fallback DM');
        return res.data;
      } catch (qrErr: any) {
        console.error('[MetaGraph] quick_reply also failed:', qrErr?.response?.data?.error || qrErr.message);
        throw qrErr;
      }
    }
  },

  /**
   * Sends a follow-up DM to an IG scoped user (Step 2 / Step 3).
   * Tries button template first, falls back to quick_reply.
   */
  async sendDirectMessage(
    igUserId: string,
    igScopedUserId: string,
    messageText: string,
    buttonTitle: string | null,
    payloadString: string | null,
    accessToken: string
  ): Promise<any> {
    if (buttonTitle && payloadString) {
      // Try button template first
      try {
        const templatePayload = {
          recipient: { id: igScopedUserId },
          message: {
            attachment: {
              type: 'template',
              payload: {
                template_type: 'button',
                text: messageText,
                buttons: [
                  {
                    type: 'postback',
                    title: buttonTitle.slice(0, 20),
                    payload: payloadString,
                  },
                ],
              },
            },
          },
        };

        const res = await axios.post(`${GRAPH_BASE}/${igUserId}/messages`, templatePayload, {
          params: { access_token: accessToken },
        });
        console.log(`[MetaGraph] ✅ Sent button template DM to ${igScopedUserId}`);
        return res.data;
      } catch (templateErr: any) {
        console.warn('[MetaGraph] Button template DM failed, using quick_reply:', templateErr?.response?.data?.error?.message || templateErr.message);
      }

      // Fallback: quick_reply
      const qrPayload = {
        recipient: { id: igScopedUserId },
        message: {
          text: messageText,
          quick_replies: [
            {
              content_type: 'text',
              title: buttonTitle.slice(0, 20),
              payload: payloadString,
            },
          ],
        },
      };

      const res = await axios.post(`${GRAPH_BASE}/${igUserId}/messages`, qrPayload, {
        params: { access_token: accessToken },
      });
      console.log(`[MetaGraph] ✅ Sent quick_reply DM to ${igScopedUserId}`);
      return res.data;
    }

    // Plain text message, no button
    const payload = {
      recipient: { id: igScopedUserId },
      message: { text: messageText },
    };

    const res = await axios.post(`${GRAPH_BASE}/${igUserId}/messages`, payload, {
      params: { access_token: accessToken },
    });
    console.log(`[MetaGraph] ✅ Sent plain text DM to ${igScopedUserId}`);
    return res.data;
  },
};

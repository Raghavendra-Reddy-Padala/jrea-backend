import { redisConnection } from '../config/redis';

export interface ActivityLogEntry {
  id: string;
  tenantId?: string;
  level: 'info' | 'success' | 'warn' | 'error';
  category: 'webhook' | 'comment' | 'dm' | 'follow_check' | 'pdf' | 'safety_net' | 'system';
  message: string;
  meta?: Record<string, any>;
  timestamp: string;
}

const LOG_LIST_KEY = 'jrea:activity_logs';
const MAX_LOGS = 150;

export async function logActivity(entry: Omit<ActivityLogEntry, 'id' | 'timestamp'>): Promise<void> {
  try {
    const fullEntry: ActivityLogEntry = {
      id: `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
      timestamp: new Date().toISOString(),
      ...entry,
    };
    await redisConnection.lpush(LOG_LIST_KEY, JSON.stringify(fullEntry));
    await redisConnection.ltrim(LOG_LIST_KEY, 0, MAX_LOGS - 1);
  } catch (_err) {
    // Logging must never crash worker execution
  }
}

export async function getActivityLogs(tenantId?: string, limit = 100): Promise<ActivityLogEntry[]> {
  try {
    const raw = await redisConnection.lrange(LOG_LIST_KEY, 0, MAX_LOGS - 1);
    const parsed: ActivityLogEntry[] = raw
      .map((item) => {
        try {
          return JSON.parse(item) as ActivityLogEntry;
        } catch {
          return null;
        }
      })
      .filter(Boolean) as ActivityLogEntry[];

    if (!tenantId) return parsed.slice(0, limit);
    return parsed
      .filter((log) => !log.tenantId || log.tenantId === 'global' || log.tenantId === tenantId)
      .slice(0, limit);
  } catch (_err) {
    return [];
  }
}

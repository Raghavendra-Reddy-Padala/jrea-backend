import { Queue } from 'bullmq';
import { redisConnection } from '../config/redis';

export interface CommentJobData {
  igAccountId: string;
  commentId: string;
  mediaId: string;
  commentText: string;
  commenterId: string;
  commenterUsername?: string;
}

export interface ButtonJobData {
  igAccountId: string;
  senderId: string; // Instagram-scoped user ID
  payloadString: string;
  messageId?: string;
}

export const commentQueue = new Queue<CommentJobData>('instagram-comment-processing', {
  connection: redisConnection,
  defaultJobOptions: {
    attempts: 3,
    backoff: {
      type: 'exponential',
      delay: 2000,
    },
    removeOnComplete: 1000,
    removeOnFail: 5000,
  },
});

export const buttonQueue = new Queue<ButtonJobData>('instagram-button-processing', {
  connection: redisConnection,
  defaultJobOptions: {
    attempts: 3,
    backoff: {
      type: 'exponential',
      delay: 1500,
    },
    removeOnComplete: 1000,
    removeOnFail: 5000,
  },
});

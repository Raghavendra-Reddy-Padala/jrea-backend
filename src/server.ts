import express, { Request, Response } from 'express';
import cors from 'cors';
import dotenv from 'dotenv';
import { apiRouter } from './routes/api';
import { authRouter } from './routes/auth';
import { webhookRouter, verifyMetaSignature } from './routes/webhooks';

// Import workers to ensure BullMQ workers start listening
import './workers/funnelWorker';

dotenv.config();

const app = express();
const port = process.env.PORT || 5000;

// Comprehensive CORS & Preflight handling
app.use((req, res, next) => {
  const origin = req.headers.origin || '*';
  res.setHeader('Access-Control-Allow-Origin', origin);
  res.setHeader('Access-Control-Allow-Credentials', 'true');
  res.setHeader('Access-Control-Allow-Methods', 'GET, HEAD, PUT, PATCH, POST, DELETE, OPTIONS');
  res.setHeader(
    'Access-Control-Allow-Headers',
    'Origin, X-Requested-With, Content-Type, Accept, Authorization, ngrok-skip-browser-warning'
  );
  res.setHeader('Access-Control-Expose-Headers', 'ngrok-skip-browser-warning');
  res.setHeader('ngrok-skip-browser-warning', '1');

  if (req.method === 'OPTIONS') {
    return res.status(204).end();
  }
  next();
});

app.use(cors({
  origin: (origin, callback) => callback(null, true),
  credentials: true,
  methods: ['GET', 'HEAD', 'PUT', 'PATCH', 'POST', 'DELETE', 'OPTIONS'],
  allowedHeaders: ['Origin', 'X-Requested-With', 'Content-Type', 'Accept', 'Authorization', 'ngrok-skip-browser-warning'],
}));

app.options('*', cors());

// Capture raw body specifically for Meta Webhook signature verification
app.use('/webhooks/instagram', express.raw({ type: 'application/json' }), (req: any, res, next) => {
  if (req.method === 'POST') {
    try {
      verifyMetaSignature(req, req.body);
      req.body = JSON.parse(req.body.toString('utf8'));
    } catch (err: any) {
      console.error('[Webhook Signature Verification Failed]', err.message);
      return res.status(401).send('Signature verification failed');
    }
  }
  next();
});

// JSON body parser for normal endpoints
app.use(express.json());

// Routes
app.use('/auth', authRouter);
app.use('/api', apiRouter);
app.use('/webhooks', webhookRouter);

// Health check
app.get('/health', (req: Request, res: Response) => {
  res.json({ status: 'healthy', timestamp: new Date() });
});

app.listen(port, () => {
  console.log(`Instagram Comment-to-DM backend running on port ${port}`);
});

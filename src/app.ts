import express from 'express';
import type { Request, Response } from 'express';
import notificationRoutes from './api/routes.js';

export const app = express();

app.use(express.json());
app.use('/api', notificationRoutes);

app.get('/health', (_req: Request, res: Response) => {
    res.status(200).json({
        status: 'UP',
        uptime: process.uptime(),
        timestamp: new Date().toISOString(),
    })
})
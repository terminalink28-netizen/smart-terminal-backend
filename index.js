import express from 'express';
import http from 'http';
import cookieParser from 'cookie-parser';
import cors from 'cors';
import 'dotenv/config';

import authRoutes from './src/routes/auth.routes.js';
import tripRoutes from './src/routes/trip.routes.js';
import trackingRoutes from './src/routes/tracking.routes.js';
import adminRoutes from './src/routes/admin.routes.js';
import driverRoutes from './src/routes/driver.routes.js';
import attendanceRoutes from './src/routes/attendance.routes.js';

import { initializeSockets, clearLiveLocations } from './src/sockets/socket.js';

const app = express();
const PORT = process.env.PORT || 5000;
const httpServer = http.createServer(app);

// Middleware
app.use(express.json({ limit: '2mb' }));
app.use(cookieParser());

const allowedOrigins = [
  'http://localhost:3000',
  'http://localhost:5173',
  'https://smart-terminal-frontend.vercel.app',
];

app.use(cors({
  origin: (origin, callback) => {
    if (!origin || allowedOrigins.includes(origin)) return callback(null, true);
    return callback(new Error('Not allowed by CORS'));
  },
  credentials: true,
}));

// Socket.IO
clearLiveLocations();
initializeSockets(httpServer);

// Health checks
app.get('/', (req, res) => res.status(200).json({
  success: true,
  message: 'Smart Terminal Backend is running.',
  api: '/api',
  health: '/api/health',
}));

app.get('/api/health', (req, res) => res.status(200).json({
  success: true,
  status: 'healthy',
  message: 'Smart Terminal API is running.',
  timestamp: new Date().toISOString(),
}));

// API routes
app.use('/api/auth', authRoutes);
app.use('/api/trips', tripRoutes);
app.use('/api/tracking', trackingRoutes);
app.use('/api/admin', adminRoutes);
app.use('/api/drivers', driverRoutes);
app.use('/api/attendance', attendanceRoutes);

// Not found
app.use((req, res) => res.status(404).json({
  success: false,
  message: 'API endpoint not found.',
  path: req.originalUrl,
}));

// Error handler
app.use((err, req, res, next) => {
  console.error('Server error:', err.message);
  if (res.headersSent) return next(err);
  res.status(err.status || 500).json({
    success: false,
    message: err.message === 'Not allowed by CORS'
      ? 'Request origin is not allowed.'
      : 'An internal server error occurred.',
  });
});

// Graceful shutdown
const shutdown = () => {
  console.log('Shutting down server...');
  clearLiveLocations();
  httpServer.close(() => {
    console.log('Server stopped.');
    process.exit(0);
  });
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

httpServer.listen(PORT, () => {
  console.log(`Backend running on port ${PORT}`);
  console.log('WebSocket server ready');
  console.log('Live tracking cache cleared');
});

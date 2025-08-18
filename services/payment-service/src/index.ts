import express,  {type Application, NextFunction, Request, Response } from 'express';
import "dotenv/config"
import cors from 'cors';

const app:Application = express();

const PORT = process.env.PORT || 3000;

app.use(cors({
  origin: process.env.CLIENT_URL || '*',
  methods: ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'],
  allowedHeaders: ['Content-Type', 'Authorization'],
  credentials: false,
}));

app.use(express.json());
app.use(express.urlencoded({ extended: true }));

app.get("/health", (req: Request, res: Response) => {
	res.json({
		ok: true
	});
});

import paymentRoutes from "./routes/payment.routes.js"
import { connectToKafka } from './kafka/producer.js';

app.use("/", paymentRoutes);

app.listen(PORT, () => {
  connectToKafka();
  console.log(`Server is running on port ${PORT}`);
});

app.use((err: any, req: Request, res: Response, next: NextFunction) => {
  return res.status(err.status || 500).send(err.message)
})
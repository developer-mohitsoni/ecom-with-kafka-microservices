import { Router } from "express";
import { PaymentController } from "../controllers/payment.controller.js";

const router = Router();

router.post("/payment-service", PaymentController.createPayment);

export default router;

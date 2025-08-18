import {type Request, Response, NextFunction} from 'express';
import { producer } from '../kafka/producer.js';

export class PaymentController{
  static async createPayment(req: Request, res: Response, next: NextFunction) {
    try {
      const {cart} = req.body;

      // Assume that we get the cookie and decrypt the user id
      const userId = "123";

      // TODO: Payment
      console.log("API endpoint hit!");

      // KAFKA
      await producer.send({
        topic: "payment-successful",
        messages: [
          {
            // key: userId,
            value: JSON.stringify({
              userId,
              cart,
              paymentStatus: "success",
            }),
          },
        ],    
      })

      return res.status(200).send("Payment successful");
    } catch (error) {
      next(error);
    }
  }
}
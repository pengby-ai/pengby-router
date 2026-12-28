// Use the official OpenAI JavaScript SDK against Pengby Router.
import OpenAI from "openai";

const client = new OpenAI({
  apiKey: process.env.PENGBY_ROUTER_KEY,
  baseURL: process.env.PENGBY_ROUTER_URL ?? "http://127.0.0.1:8080/v1",
});

const completion = await client.chat.completions.create({
  model: process.env.PENGBY_MODEL ?? "fast",
  messages: [{ role: "user", content: "Return a short greeting." }],
});

console.log(completion.choices[0].message);

const express = require('express')
const { formatRelative } = require("date-fns");
const promClient = require('prom-client');

const app = express()
const port = 3000

const serviceStartTime = new Date()

const funMessages = [
  "Im a regular server, I'm a cool server 😎",
  "Serving bytes and good vibes since startup ✨",
  "You again? I'm flattered 🥰",
  "Plot twist: the real API was the friends we made along the way 🤝",
  "I run on coffee and HTTP requests ☕",
  "Error 200: Everything is actually fine for once 🎉",
  "Beep boop, I am definitely not a robot 🤖",
  "Welcome! I've been expecting you... just kidding, I have no memory 🧠",
  "This response was handcrafted with love and JavaScript 💙",
  "I could've been a database, but I chose a life of service 🫡",
]

// Test metrics
promClient.collectDefaultMetrics();

const httpRequestsTotal = new promClient.Counter({
  name: 'web_http_requests_total',
  help: 'Total HTTP requests handled by the web service',
  labelNames: ['method', 'route', 'status'],
});

const httpRequestDuration = new promClient.Histogram({
  name: 'web_http_request_duration_seconds',
  help: 'HTTP request duration in seconds',
  labelNames: ['method', 'route', 'status'],
  buckets: [0.005, 0.01, 0.05, 0.1, 0.5, 1, 2],
});

const inFlightRequests = new promClient.Gauge({
  name: 'web_http_requests_in_flight',
  help: 'HTTP requests currently being processed',
});

const funMessagesServed = new promClient.Counter({
  name: 'web_fun_messages_served_total',
  help: 'Fun messages served, by message index',
  labelNames: ['index'],
});

app.use((req, res, next) => {
  inFlightRequests.inc()
  const end = httpRequestDuration.startTimer()
  res.on('finish', () => {
    const labels = { method: req.method, route: req.route?.path ?? 'unmatched', status: res.statusCode }
    httpRequestsTotal.inc(labels)
    end(labels)
    inFlightRequests.dec()
  })
  next()
})

app.get('/', (req, res) => {
  const index = Math.floor(Math.random() * funMessages.length)
  const message = funMessages[index]
  funMessagesServed.inc({ index })
  console.log("Request received at", new Date().toISOString())
  console.log("x-forwarded-for:", req.get('x-forwarded-for'))
  console.log("x-real-ip:", req.get('x-real-ip'))
  console.log("Processing at", new Date().toISOString())
  res.send(`
		<div style="font-family: sans-serif; max-width: 600px; margin: 40px auto; padding: 30px; background: #f0f4ff; border: 2px solid #4a6cf7; border-radius: 12px; box-shadow: 0 4px 12px rgba(74,108,247,0.15);">
			<h1 style="color: #4a6cf7; margin-top: 0;">Ping Pong Service 🏓 22june2026</h1>
			<p style="color: #555; font-size: 1.1em;">${message}</p>
			<p style="color: #888; font-style: italic;">Know your IP and Browser</p>
			<table style="width: 100%; border-collapse: collapse;">
				<tr><td style="padding: 10px; border-bottom: 1px solid #ccd5f7; font-weight: bold; color: #333;">Environment</td><td style="padding: 10px; border-bottom: 1px solid #ccd5f7;">${process.env.ENV}</td></tr>
				<tr><td style="padding: 10px; border-bottom: 1px solid #ccd5f7; font-weight: bold; color: #333;">Started</td><td style="padding: 10px; border-bottom: 1px solid #ccd5f7;">${formatRelative(serviceStartTime, new Date())}</td></tr>
				<tr><td style="padding: 10px; border-bottom: 1px solid #ccd5f7; font-weight: bold; color: #333;">Browser</td><td style="padding: 10px; border-bottom: 1px solid #ccd5f7;">${req.get('User-Agent')}</td></tr>
				<tr><td style="padding: 10px; border-bottom: 1px solid #ccd5f7; font-weight: bold; color: #333;">IP</td><td style="padding: 10px; border-bottom: 1px solid #ccd5f7;">${req.ip}</td></tr>
				<tr><td style="padding: 10px; border-bottom: 1px solid #ccd5f7; font-weight: bold; color: #333;">X-Forwarded-For</td><td style="padding: 10px; border-bottom: 1px solid #ccd5f7;">${req.get('x-forwarded-for')}</td></tr>
				<tr><td style="padding: 10px; font-weight: bold; color: #333;">X-Real-IP</td><td style="padding: 10px;">${req.get('x-real-ip')}</td></tr>
			</table>
		</div>
	`)
})

app.get('/crash', (req, res) => {
  const fs = require('fs')
  fs.readFileSync('/nonexistent/file/that/does/not/exist.txt')
})

app.listen(port, () => {
  console.log("\nWeb service arg:", process.argv)
  console.log("\nWeb service env:", process.env.ENV)
  console.log("\nWeb service DB host:", process.env.DB_HOST)
  console.log("\nWeb service started on port:", port)
})

// Metrics server — separate port
const metrics = express();

metrics.get('/metrics', async (req, res) => {
  console.log("Metrics request received at", new Date().toISOString())
  res.set('Content-Type', promClient.register.contentType);
  res.end(await promClient.register.metrics());
});

metrics.listen(9090, () => console.log('Metrics on port 9090'));


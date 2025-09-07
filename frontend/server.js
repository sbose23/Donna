// server.js - Node.js Backend for Audio Pipeline
// Run: npm init -y && npm install express cors solclientjs groq-sdk dotenv ws
// Then: node server.js

const express = require("express");
const cors = require("cors");
const WebSocket = require("ws");
// const solace = require('solclientjs');
require("dotenv").config();

const app = express();
const PORT = process.env.PORT || 3001;

app.use(cors());
app.use(express.json());

// Configuration
const config = {
  solace: {
    host: process.env.SOLACE_HOST || "mr-connection-xxx.messaging.solace.cloud",
    vpn: process.env.SOLACE_VPN || "your-vpn-name",
    username: process.env.SOLACE_USERNAME || "solace-cloud-client",
    password: process.env.SOLACE_PASSWORD || "your-password",
  },
  groq: {
    apiKey: process.env.GROQ_API_KEY || "",
  },
};

// Solace setup
let solaceSession = null;
let solaceConnected = false;

// Initialize Solace
function initSolace() {
  try {
    const factoryProps = new solace.SolclientFactoryProperties();
    factoryProps.profile = solace.SolclientFactoryProfiles.version10;
    solace.SolclientFactory.init(factoryProps);

    connectToSolace();
  } catch (error) {
    console.error("Solace initialization error:", error);
  }
}

// Connect to Solace
function connectToSolace() {
  try {
    const sessionProperties = {
      url: `wss://${config.solace.host}:443`,
      vpnName: config.solace.vpn,
      userName: config.solace.username,
      password: config.solace.password,
      reconnectRetries: 10,
    };

    solaceSession = solace.SolclientFactory.createSession(sessionProperties);

    solaceSession.on(solace.SessionEventCode.UP_NOTICE, () => {
      console.log("✅ Connected to Solace Event Mesh");
      solaceConnected = true;
      subscribeToTopics();
    });

    solaceSession.on(solace.SessionEventCode.DISCONNECTED, () => {
      console.log("❌ Disconnected from Solace");
      solaceConnected = false;
    });

    solaceSession.on(solace.SessionEventCode.MESSAGE, handleSolaceMessage);

    solaceSession.connect();
  } catch (error) {
    console.error("Solace connection error:", error);
  }
}

// Subscribe to topics
function subscribeToTopics() {
  const topics = [
    "agent/audio/stream",
    "agent/commands",
    "agent/wake-word",
    "agent/responses",
  ];

  topics.forEach((topic) => {
    try {
      solaceSession.subscribe(
        solace.SolclientFactory.createTopicDestination(topic),
        true,
        topic,
        10000
      );
      console.log(`📥 Subscribed to ${topic}`);
    } catch (error) {
      console.error(`Failed to subscribe to ${topic}:`, error);
    }
  });
}

// Handle Solace messages
function handleSolaceMessage(message) {
  const topic = message.getDestination().getName();
  const payload = message.getBinaryAttachment();

  try {
    const data = JSON.parse(payload);
    console.log(`📨 Message on ${topic}:`, data);

    // Process based on topic
    switch (topic) {
      case "agent/commands":
        processCommand(data);
        break;
      case "agent/audio/stream":
        processAudioStream(data);
        break;
      case "agent/wake-word":
        handleWakeWord(data);
        break;
    }

    // Broadcast to WebSocket clients
    broadcastToClients({
      type: "solace_message",
      topic,
      data,
    });
  } catch (error) {
    console.error("Error processing message:", error);
  }
}

// Publish to Solace
function publishToSolace(topic, data) {
  if (!solaceConnected || !solaceSession) {
    console.warn("Solace not connected");
    return;
  }

  try {
    const message = solace.SolclientFactory.createMessage();
    message.setDestination(
      solace.SolclientFactory.createTopicDestination(topic)
    );
    message.setBinaryAttachment(JSON.stringify(data));
    message.setDeliveryMode(solace.MessageDeliveryModeType.DIRECT);

    solaceSession.send(message);
    console.log(`📤 Published to ${topic}`);
  } catch (error) {
    console.error("Publish error:", error);
  }
}

// Process command with LLM
async function processCommand(data) {
  const { text, userId, sessionId } = data;

  console.log(`🤖 Processing command: "${text}"`);

  try {
    // Call Groq API (or your preferred LLM)
    const response = await callGroqAPI(text);

    // Publish response
    publishToSolace("agent/responses", {
      command: text,
      response: response,
      userId,
      sessionId,
      timestamp: new Date().toISOString(),
    });

    // Return for TTS
    return response;
  } catch (error) {
    console.error("Command processing error:", error);
    return "I encountered an error processing your request.";
  }
}

// Call Groq API
async function callGroqAPI(prompt) {
  if (!config.groq.apiKey) {
    // Return mock response if no API key
    return getMockResponse(prompt);
  }

  try {
    const Groq = require("groq-sdk");
    const groq = new Groq({ apiKey: config.groq.apiKey });

    const completion = await groq.chat.completions.create({
      messages: [
        {
          role: "system",
          content:
            "You are a helpful AI agent in a video call. Be concise and friendly. Respond in 1-2 sentences max. Focus on being helpful for verification, reports, and feedback tasks.",
        },
        {
          role: "user",
          content: prompt,
        },
      ],
      model: "llama3-8b-8192",
      temperature: 0.7,
      max_tokens: 100,
    });

    return completion.choices[0].message.content;
  } catch (error) {
    console.error("Groq API error:", error);
    return getMockResponse(prompt);
  }
}

// Mock responses for testing
function getMockResponse(prompt) {
  const lowerPrompt = prompt.toLowerCase();

  if (lowerPrompt.includes("verify")) {
    return "I can verify that information. Based on my analysis, the claim appears to be accurate.";
  } else if (lowerPrompt.includes("report")) {
    return "I'll generate a comprehensive report and send it to you shortly.";
  } else if (lowerPrompt.includes("summary")) {
    return "Here's a summary of our discussion: We covered the key points about the project implementation.";
  } else if (lowerPrompt.includes("feedback")) {
    return "Based on what you've shared, I suggest focusing on the core features first.";
  } else if (lowerPrompt.includes("hello") || lowerPrompt.includes("hi")) {
    return "Hello! I'm here to assist you during this call.";
  } else {
    return "I understand. Let me help you with that.";
  }
}

// Process audio stream
function processAudioStream(data) {
  // Handle raw audio data for more advanced processing
  console.log("Audio stream received:", data.length, "bytes");
  // You can add Whisper API or other STT processing here
}

// Handle wake word detection
function handleWakeWord(data) {
  console.log("✨ Wake word detected:", data);
  publishToSolace("agent/status", {
    status: "active",
    message: "Agent is listening",
    timestamp: new Date().toISOString(),
  });
}

// WebSocket server for real-time communication
const wss = new WebSocket.Server({ port: 3002 });
const clients = new Set();

wss.on("connection", (ws) => {
  clients.add(ws);
  console.log("🔌 WebSocket client connected");

  ws.on("message", async (message) => {
    try {
      const data = JSON.parse(message);

      switch (data.type) {
        case "command":
          const response = await processCommand(data);
          ws.send(
            JSON.stringify({
              type: "response",
              response,
            })
          );
          break;

        case "audio":
          publishToSolace("agent/audio/stream", data);
          break;

        case "wake-word":
          handleWakeWord(data);
          break;
      }
    } catch (error) {
      console.error("WebSocket message error:", error);
    }
  });

  ws.on("close", () => {
    clients.delete(ws);
    console.log("🔌 WebSocket client disconnected");
  });
});

// Broadcast to all WebSocket clients
function broadcastToClients(data) {
  const message = JSON.stringify(data);
  clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  });
}

// REST API Endpoints
app.post("/api/process-command", async (req, res) => {
  const { command, userId, sessionId } = req.body;

  try {
    const response = await processCommand({
      text: command,
      userId,
      sessionId,
    });

    res.json({ success: true, response });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

app.post("/api/verify", async (req, res) => {
  const { claim } = req.body;

  // Implement fact-checking logic here
  // For now, using LLM
  const prompt = `Verify this claim and respond with whether it's true or false: "${claim}"`;
  const response = await callGroqAPI(prompt);

  res.json({
    claim,
    verification: response,
    timestamp: new Date().toISOString(),
  });
});

app.get("/api/status", (req, res) => {
  res.json({
    server: "running",
    solace: solaceConnected ? "connected" : "disconnected",
    websocket: clients.size + " clients connected",
    timestamp: new Date().toISOString(),
  });
});

// Start server
app.listen(PORT, () => {
  console.log(`🚀 Server running on http://localhost:${PORT}`);
  console.log(`🔌 WebSocket server on ws://localhost:3002`);
  initSolace();
});

// Graceful shutdown
process.on("SIGINT", () => {
  console.log("\nShutting down gracefully...");

  if (solaceSession) {
    solaceSession.disconnect();
  }

  wss.close();
  process.exit(0);
});

// .env file template (create this file):
/*
SOLACE_HOST=mr-connection-xxx.messaging.solace.cloud
SOLACE_VPN=your-vpn-name
SOLACE_USERNAME=solace-cloud-client
SOLACE_PASSWORD=your-password
GROQ_API_KEY=your-groq-api-key
PORT=3001
*/

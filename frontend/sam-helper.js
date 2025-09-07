// sam-helper.js - Backend helper for SAM integration
// Handles context management and SAM API communication

const express = require('express');
const cors = require('cors');
const fetch = require('node-fetch');
const WebSocket = require('ws');

const app = express();
const PORT = 3003;

app.use(cors());
app.use(express.json());
app.use(express.static('.'));

// Configuration
const config = {
    samBaseUrl: process.env.SAM_URL || 'http://localhost:8080',
    samToken: process.env.SAM_TOKEN || 'token',
    defaultAgent: process.env.SAM_AGENT || 'OrchestratorAgent'
};

// Context store (in-memory for demo, use Redis in production)
const contextStore = new Map();

// WebSocket for real-time updates
const wss = new WebSocket.Server({ port: 3004 });
const clients = new Set();

wss.on('connection', (ws) => {
    clients.add(ws);
    console.log('Client connected via WebSocket');
    
    ws.on('close', () => {
        clients.delete(ws);
        console.log('Client disconnected');
    });
});

// Broadcast to all WebSocket clients
function broadcast(data) {
    const message = JSON.stringify(data);
    clients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(message);
        }
    });
}

// API Endpoints

// Submit task to SAM with context
app.post('/api/sam/submit', async (req, res) => {
    const { 
        prompt, 
        context, 
        sessionId = 'default', 
        agentName = config.defaultAgent 
    } = req.body;
    
    try {
        // Build enhanced prompt with context
        const enhancedPrompt = buildEnhancedPrompt(prompt, context);
        
        // Submit to SAM
        const taskId = await submitToSAM(agentName, enhancedPrompt);
        
        // Store task info
        contextStore.set(taskId, {
            sessionId,
            originalPrompt: prompt,
            context,
            submittedAt: Date.now(),
            status: 'pending'
        });
        
        // Start polling for result
        pollForResult(taskId);
        
        res.json({ 
            success: true, 
            taskId,
            message: 'Task submitted to SAM'
        });
        
        // Notify WebSocket clients
        broadcast({
            type: 'task_submitted',
            taskId,
            sessionId
        });
        
    } catch (error) {
        console.error('Error submitting to SAM:', error);
        res.status(500).json({ 
            success: false, 
            error: error.message 
        });
    }
});

// Get task status
app.get('/api/sam/task/:taskId', async (req, res) => {
    const { taskId } = req.params;
    
    try {
        const result = await checkTaskStatus(taskId);
        const contextInfo = contextStore.get(taskId) || {};
        
        res.json({
            ...result,
            ...contextInfo
        });
    } catch (error) {
        res.status(500).json({ 
            success: false, 
            error: error.message 
        });
    }
});

// Store conversation context
app.post('/api/context/:sessionId', (req, res) => {
    const { sessionId } = req.params;
    const { entries } = req.body;
    
    const key = `context_${sessionId}`;
    let existing = contextStore.get(key) || [];
    existing = [...existing, ...entries];
    
    // Keep only last 100 entries
    if (existing.length > 100) {
        existing = existing.slice(-100);
    }
    
    contextStore.set(key, existing);
    
    res.json({ 
        success: true, 
        stored: entries.length,
        total: existing.length 
    });
});

// Get conversation context
app.get('/api/context/:sessionId', (req, res) => {
    const { sessionId } = req.params;
    const seconds = parseInt(req.query.seconds) || 30;
    
    const key = `context_${sessionId}`;
    const allContext = contextStore.get(key) || [];
    
    const cutoff = Date.now() - (seconds * 1000);
    const recentContext = allContext.filter(e => e.timestamp > cutoff);
    
    res.json({ 
        sessionId,
        context: recentContext,
        total: allContext.length
    });
});

// Process command with full context
app.post('/api/process-command', async (req, res) => {
    const { 
        command, 
        sessionId = 'default',
        includeContext = true,
        contextSeconds = 30 
    } = req.body;
    
    try {
        let context = [];
        
        if (includeContext) {
            const key = `context_${sessionId}`;
            const allContext = contextStore.get(key) || [];
            const cutoff = Date.now() - (contextSeconds * 1000);
            context = allContext.filter(e => e.timestamp > cutoff);
        }
        
        // Analyze command intent
        const intent = analyzeIntent(command);
        
        // Build appropriate prompt based on intent
        let prompt = command;
        
        if (intent.type === 'verification' && context.length > 0) {
            // Find relevant context for verification
            const relevantContext = findRelevantContext(context, intent.target);
            prompt = `Verify the following statement based on context:\n`;
            prompt += `Statement: "${relevantContext}"\n`;
            prompt += `User query: "${command}"`;
        } else if (intent.type === 'recall' && context.length > 0) {
            // Include full context for recall
            prompt = buildEnhancedPrompt(command, context);
        }
        
        // Submit to SAM
        const taskId = await submitToSAM(config.defaultAgent, prompt);
        
        // Store and track
        contextStore.set(taskId, {
            sessionId,
            command,
            intent,
            context: context.slice(-10), // Store last 10 for reference
            submittedAt: Date.now(),
            status: 'pending'
        });
        
        // Poll for result
        pollForResult(taskId);
        
        res.json({
            success: true,
            taskId,
            intent,
            contextUsed: context.length
        });
        
    } catch (error) {
        console.error('Error processing command:', error);
        res.status(500).json({
            success: false,
            error: error.message
        });
    }
});

// Health check
app.get('/api/health', (req, res) => {
    res.json({
        status: 'healthy',
        samUrl: config.samBaseUrl,
        activeSessions: contextStore.size,
        wsClients: clients.size,
        timestamp: new Date().toISOString()
    });
});

// Helper Functions

// Build enhanced prompt with context
function buildEnhancedPrompt(prompt, context) {
    if (!context || context.length === 0) {
        return prompt;
    }
    
    let enhanced = 'CONVERSATION CONTEXT:\n';
    enhanced += '---\n';
    
    context.forEach(entry => {
        const time = new Date(entry.timestamp).toLocaleTimeString();
        enhanced += `[${time}] ${entry.speaker}: ${entry.text}\n`;
    });
    
    enhanced += '---\n\n';
    enhanced += `USER REQUEST: ${prompt}\n\n`;
    enhanced += 'Please respond based on the conversation context above. ';
    enhanced += 'If the request refers to something mentioned earlier, use that context in your response.';
    
    return enhanced;
}

// Submit task to SAM
async function submitToSAM(agentName, prompt) {
    const url = `${config.samBaseUrl}/api/v2/tasks`;
    
    const formData = new URLSearchParams();
    formData.append('agent_name', agentName);
    formData.append('prompt', prompt);
    
    const response = await fetch(url, {
        method: 'POST',
        headers: {
            'Authorization': `Bearer ${config.samToken}`,
            'Content-Type': 'application/x-www-form-urlencoded'
        },
        body: formData.toString()
    });
    
    if (!response.ok) {
        const error = await response.text();
        throw new Error(`SAM API error: ${response.status} - ${error}`);
    }
    
    const data = await response.json();
    return data.task_id || data.id;
}

// Check task status
async function checkTaskStatus(taskId) {
    const url = `${config.samBaseUrl}/api/v2/tasks/${taskId}`;
    
    const response = await fetch(url, {
        headers: {
            'Authorization': `Bearer ${config.samToken}`
        }
    });
    
    if (!response.ok) {
        throw new Error(`Failed to get task status: ${response.status}`);
    }
    
    return await response.json();
}

// Poll for task result
async function pollForResult(taskId, attempts = 0) {
    const maxAttempts = 30;
    const pollInterval = 1000;
    
    if (attempts >= maxAttempts) {
        const taskInfo = contextStore.get(taskId);
        if (taskInfo) {
            taskInfo.status = 'timeout';
            taskInfo.error = 'Task timed out';
        }
        
        broadcast({
            type: 'task_timeout',
            taskId
        });
        return;
    }
    
    try {
        const result = await checkTaskStatus(taskId);
        
        if (result.status === 'completed' || result.result) {
            // Update stored info
            const taskInfo = contextStore.get(taskId);
            if (taskInfo) {
                taskInfo.status = 'completed';
                taskInfo.result = result.result || result.response;
                taskInfo.completedAt = Date.now();
            }
            
            // Broadcast result
            broadcast({
                type: 'task_completed',
                taskId,
                result: result.result || result.response
            });
            
        } else if (result.status === 'failed' || result.error) {
            // Update stored info
            const taskInfo = contextStore.get(taskId);
            if (taskInfo) {
                taskInfo.status = 'failed';
                taskInfo.error = result.error || 'Task failed';
            }
            
            // Broadcast error
            broadcast({
                type: 'task_failed',
                taskId,
                error: result.error
            });
            
        } else {
            // Still processing, poll again
            setTimeout(() => {
                pollForResult(taskId, attempts + 1);
            }, pollInterval);
        }
    } catch (error) {
        console.error(`Polling error for task ${taskId}:`, error);
        setTimeout(() => {
            pollForResult(taskId, attempts + 1);
        }, pollInterval * 2); // Back off on error
    }
}

// Analyze command intent
function analyzeIntent(command) {
    const lower = command.toLowerCase();
    
    if (lower.includes('verify') || lower.includes('correct') || lower.includes('true')) {
        return { 
            type: 'verification',
            target: extractTarget(command)
        };
    } else if (lower.includes('what') && (lower.includes('said') || lower.includes('mentioned'))) {
        return {
            type: 'recall',
            target: extractTarget(command)
        };
    } else if (lower.includes('summarize') || lower.includes('summary')) {
        return { type: 'summary' };
    } else if (lower.includes('explain')) {
        return { type: 'explanation' };
    } else {
        return { type: 'general' };
    }
}

// Extract target from command
function extractTarget(command) {
    // Simple extraction - can be enhanced with NLP
    if (command.includes('they')) return 'other';
    if (command.includes('you')) return 'self';
    if (command.includes('we')) return 'both';
    return 'unknown';
}

// Find relevant context
function findRelevantContext(context, target) {
    // Find the most recent relevant statement
    const reversed = [...context].reverse();
    
    if (target === 'other') {
        // Find last statement not from user
        const found = reversed.find(e => e.speaker !== 'You' && e.speaker !== 'User');
        return found ? found.text : 'No relevant context found';
    }
    
    // Return last significant statement
    const found = reversed.find(e => e.text && e.text.length > 10);
    return found ? found.text : 'No relevant context found';
}

// Start server
app.listen(PORT, () => {
    console.log(`🚀 SAM Helper running on http://localhost:${PORT}`);
    console.log(`🔌 WebSocket on ws://localhost:3004`);
    console.log(`🤖 SAM endpoint: ${config.samBaseUrl}`);
    console.log(`📝 Ready to process voice commands with context`);
});

// Graceful shutdown
process.on('SIGINT', () => {
    console.log('\nShutting down gracefully...');
    wss.close();
    process.exit(0);
});

// Export for testing
module.exports = {
    buildEnhancedPrompt,
    analyzeIntent,
    findRelevantContext
};
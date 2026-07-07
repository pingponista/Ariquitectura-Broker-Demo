import http from 'http';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { WebSocketServer } from 'ws';
import crypto from 'crypto';

const PORT = process.env.PORT || 8080;
const ACK_TIMEOUT = 5000; // 5 segundos
const MAX_RETRIES = 3;

// Obtener rutas relativas en ES modules
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// Estado del Broker
const subscriptions = new Map(); // topic -> Set(clientId)
const durableSubscriptions = new Map(); // clientId -> Set(topic)
const offlineQueues = new Map(); // clientId -> Array(messages)
const activeClients = new Map(); // clientId -> ws
const wsToClientId = new Map(); // ws -> clientId
const pendingAcks = new Map(); // msgId -> { clientId, message, retries, timeoutId }

// Estado del Dashboard
const dashboards = new Set();
let totalPublished = 0;

// Configuración del servidor HTTP
const CONTENT_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.ico': 'image/x-icon'
};

const server = http.createServer((req, res) => {
  let filePath = req.url === '/' ? '/index.html' : req.url;
  const fullPath = path.join(__dirname, 'public', filePath);

  const ext = path.extname(fullPath).toLowerCase();
  const contentType = CONTENT_TYPES[ext] || 'application/octet-stream';

  fs.readFile(fullPath, (err, content) => {
    if (err) {
      if (err.code === 'ENOENT') {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('404 Not Found');
      } else {
        res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end(`Server Error: ${err.code}`);
      }
    } else {
      res.writeHead(200, { 'Content-Type': contentType });
      res.end(content, 'utf-8');
    }
  });
});

// Adjuntar WebSocket Server al servidor HTTP
const wss = new WebSocketServer({ server });

function broadcastState() {
  if (dashboards.size === 0) return;

  const state = {
    type: 'STATE_UPDATE',
    activeClients: Array.from(activeClients.keys()),
    subscriptions: Object.fromEntries(
      Array.from(subscriptions.entries()).map(([topic, set]) => [topic, Array.from(set)])
    ),
    durableSubscriptions: Object.fromEntries(
      Array.from(durableSubscriptions.entries()).map(([cId, set]) => [cId, Array.from(set)])
    ),
    offlineQueues: Object.fromEntries(
      Array.from(offlineQueues.entries()).map(([cId, msgs]) => [cId, msgs.length])
    ),
    totalPublished
  };

  const stateString = JSON.stringify(state);
  for (const dbWs of dashboards) {
    if (dbWs.readyState === dbWs.OPEN) {
      dbWs.send(stateString);
    }
  }
}

wss.on('connection', (ws) => {
  ws.on('message', (rawData) => {
    try {
      const data = JSON.parse(rawData.toString());
      handleMessage(ws, data);
    } catch (err) {
      console.error('[Broker] Error al parsear mensaje:', err.message);
      sendError(ws, 'Mensaje no válido o formato incorrecto');
    }
  });

  ws.on('close', () => {
    handleDisconnect(ws);
  });

  ws.on('error', (err) => {
    console.error('[Broker] Error en conexión WebSocket:', err.message);
  });
});

function handleMessage(ws, data) {
  const { type, clientId, topic, payload, msgId, correlationId, role } = data;

  switch (type) {
    case 'CONNECT': {
      if (!clientId) {
        return sendError(ws, 'clientId requerido para conectar');
      }

      // Si es un monitor del dashboard, registrar de forma separada
      if (role === 'dashboard') {
        dashboards.add(ws);
        wsToClientId.set(ws, `dashboard-${clientId}`);
        console.log(`[Broker] Monitor Dashboard conectado: ${clientId}`);
        ws.send(JSON.stringify({ type: 'CONN_ACK', success: true }));
        broadcastState();
        break;
      }
      
      // Registrar cliente estándar activo
      activeClients.set(clientId, ws);
      wsToClientId.set(ws, clientId);
      console.log(`[Broker] Cliente conectado: ${clientId}`);

      // Inicializar cola offline si es la primera vez
      if (!offlineQueues.has(clientId)) {
        offlineQueues.set(clientId, []);
      }

      // Enviar confirmación de conexión
      ws.send(JSON.stringify({ type: 'CONN_ACK', success: true }));

      // Vaciar cola offline
      flushOfflineQueue(clientId);
      broadcastState();
      break;
    }

    case 'SUBSCRIBE': {
      const cId = wsToClientId.get(ws);
      if (!cId) return sendError(ws, 'Cliente no autenticado. Envíe CONNECT primero.');
      if (!topic) return sendError(ws, 'topic requerido para suscribirse');

      const isDurable = !!(payload && payload.durable);

      // Registrar suscripción
      if (!subscriptions.has(topic)) {
        subscriptions.set(topic, new Set());
      }
      subscriptions.get(topic).add(cId);

      // Registrar durabilidad
      if (isDurable) {
        if (!durableSubscriptions.has(cId)) {
          durableSubscriptions.set(cId, new Set());
        }
        durableSubscriptions.get(cId).add(topic);
      }

      console.log(`[Broker] Cliente '${cId}' suscrito a '${topic}' (Duradera: ${isDurable})`);
      ws.send(JSON.stringify({ type: 'SUB_ACK', topic, correlationId, success: true }));
      broadcastState();
      break;
    }

    case 'UNSUBSCRIBE': {
      const cId = wsToClientId.get(ws);
      if (!cId) return sendError(ws, 'Cliente no autenticado');
      if (!topic) return sendError(ws, 'topic requerido para desuscribirse');

      if (subscriptions.has(topic)) {
        subscriptions.get(topic).delete(cId);
      }

      if (durableSubscriptions.has(cId)) {
        durableSubscriptions.get(cId).delete(topic);
      }

      console.log(`[Broker] Cliente '${cId}' desuscrito de '${topic}'`);
      ws.send(JSON.stringify({ type: 'UNSUB_ACK', topic, correlationId, success: true }));
      broadcastState();
      break;
    }

    case 'PUBLISH': {
      if (!topic) return sendError(ws, 'topic requerido para publicar');
      
      console.log(`[Broker] Mensaje recibido de productor en tópico '${topic}'`);
      totalPublished += 1;

      // Enviar confirmación PUB_ACK
      ws.send(JSON.stringify({ type: 'PUB_ACK', correlationId, success: true }));

      // Distribuir a los suscriptores
      distributeMessage(topic, payload);
      break;
    }

    case 'ACK': {
      const cId = wsToClientId.get(ws);
      if (!cId) return sendError(ws, 'Cliente no autenticado');
      if (!msgId) return sendError(ws, 'msgId requerido para ACK');

      const pending = pendingAcks.get(msgId);
      if (pending) {
        clearTimeout(pending.timeoutId);
        pendingAcks.delete(msgId);
        console.log(`[Broker] ACK recibido del Cliente '${cId}' para el mensaje '${msgId}'`);
        broadcastState();
      } else {
        console.warn(`[Broker] Recibido ACK para mensaje inexistente o ya confirmado: '${msgId}'`);
      }
      break;
    }

    case 'PING': {
      ws.send(JSON.stringify({ type: 'PONG' }));
      break;
    }

    default:
      console.warn(`[Broker] Tipo de mensaje desconocido: ${type}`);
      sendError(ws, `Tipo de mensaje no soportado: ${type}`);
  }
}

function distributeMessage(topic, payload) {
  const subscribers = subscriptions.get(topic);
  if (!subscribers || subscribers.size === 0) {
    console.log(`[Broker] Sin suscriptores activos para el tópico '${topic}'`);
    broadcastState();
    return;
  }

  for (const clientId of subscribers) {
    const ws = activeClients.get(clientId);
    const msgId = crypto.randomUUID();
    const eventMessage = {
      type: 'EVENT',
      topic,
      payload,
      msgId
    };

    if (ws && ws.readyState === ws.OPEN) {
      sendMessageToConsumer(clientId, ws, eventMessage);
    } else {
      const isDurable = durableSubscriptions.get(clientId)?.has(topic);
      if (isDurable) {
        if (!offlineQueues.has(clientId)) {
          offlineQueues.set(clientId, []);
        }
        offlineQueues.get(clientId).push(eventMessage);
        console.log(`[Broker] Cliente duradero '${clientId}' desconectado. Mensaje '${msgId}' encolado en cola offline.`);
      }
    }
  }
  broadcastState();
}

function sendMessageToConsumer(clientId, ws, eventMessage) {
  const { msgId, topic } = eventMessage;
  
  ws.send(JSON.stringify(eventMessage));
  console.log(`[Broker] Mensaje distribuido a Cliente '${clientId}' en tópico '${topic}' (msgId: ${msgId})`);

  const timeoutId = setTimeout(() => handleAckTimeout(msgId), ACK_TIMEOUT);

  pendingAcks.set(msgId, {
    clientId,
    message: eventMessage,
    retries: 0,
    timeoutId
  });
}

function handleAckTimeout(msgId) {
  const pending = pendingAcks.get(msgId);
  if (!pending) return;

  const { clientId, message, retries } = pending;
  const ws = activeClients.get(clientId);

  if (ws && ws.readyState === ws.OPEN) {
    if (retries < MAX_RETRIES) {
      pending.retries += 1;
      console.warn(`[Broker] Reintento ${pending.retries}/${MAX_RETRIES} para mensaje '${msgId}' enviado a '${clientId}'`);
      
      ws.send(JSON.stringify(message));
      pending.timeoutId = setTimeout(() => handleAckTimeout(msgId), ACK_TIMEOUT);
    } else {
      console.error(`[Broker] Mensaje '${msgId}' superó reintentos máximos para el cliente '${clientId}'. Desconectando cliente.`);
      pendingAcks.delete(msgId);
      ws.terminate();
    }
  } else {
    console.warn(`[Broker] Timeout de ACK para mensaje '${msgId}' pero el cliente '${clientId}' está desconectado.`);
  }
}

function handleDisconnect(ws) {
  const clientId = wsToClientId.get(ws);
  if (!clientId) return;

  if (clientId.startsWith('dashboard-')) {
    dashboards.delete(ws);
    wsToClientId.delete(ws);
    console.log(`[Broker] Monitor Dashboard desconectado: ${clientId.substring(10)}`);
    return;
  }

  console.log(`[Broker] Cliente desconectado: ${clientId}`);
  activeClients.delete(clientId);
  wsToClientId.delete(ws);

  // Re-encolar mensajes pendientes de ACK
  for (const [msgId, pending] of pendingAcks.entries()) {
    if (pending.clientId === clientId) {
      clearTimeout(pending.timeoutId);
      pendingAcks.delete(msgId);

      const { topic } = pending.message;
      const isDurable = durableSubscriptions.get(clientId)?.has(topic);
      if (isDurable) {
        if (!offlineQueues.has(clientId)) {
          offlineQueues.set(clientId, []);
        }
        offlineQueues.get(clientId).unshift(pending.message);
        console.log(`[Broker] Mensaje sin ACK '${msgId}' devuelto a la cola offline de '${clientId}' debido a desconexión.`);
      }
    }
  }
  broadcastState();
}

function flushOfflineQueue(clientId) {
  const queue = offlineQueues.get(clientId) || [];
  if (queue.length === 0) return;

  const ws = activeClients.get(clientId);
  if (!ws || ws.readyState !== ws.OPEN) return;

  console.log(`[Broker] Enviando ${queue.length} mensajes encolados offline al cliente duradero '${clientId}'...`);

  const messagesToSend = [...queue];
  offlineQueues.set(clientId, []);

  for (const eventMessage of messagesToSend) {
    sendMessageToConsumer(clientId, ws, eventMessage);
  }
}

function sendError(ws, reason) {
  if (ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify({ type: 'ERROR', reason }));
  }
}

server.listen(PORT, () => {
  console.log(`[Broker] Servidor HTTP y WebSocket escuchando en el puerto ${PORT}`);
});

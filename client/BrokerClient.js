import WebSocket from 'ws';
import crypto from 'crypto';

export class BrokerClient {
  constructor({ url = 'ws://localhost:8080', clientId }) {
    if (!clientId) {
      throw new Error('clientId es requerido');
    }
    this.url = url;
    this.clientId = clientId;
    this.ws = null;
    this.isConnected = false;
    
    // Almacenamiento local para suscripciones: topic -> { callback, durable }
    this.subscriptions = new Map();
    
    // Promesas pendientes de confirmación del productor: correlationId -> { resolve, reject, timeoutId }
    this.pendingPublishes = new Map();
    
    // Promesa de conexión pendiente: { resolve, reject }
    this.connectPromise = null;

    // Control de reconexión
    this.reconnectAttempts = 0;
    this.maxReconnectDelay = 30000; // Máximo 30 segundos
    this.reconnectTimer = null;
    this.isForceClosed = false;

    // Heartbeat
    this.pingInterval = null;
  }

  connect() {
    this.isForceClosed = false;
    return new Promise((resolve, reject) => {
      this.connectPromise = { resolve, reject };
      this._establishConnection();
    });
  }

  _establishConnection() {
    console.log(`[Cliente: ${this.clientId}] Conectando a ${this.url}...`);
    this.ws = new WebSocket(this.url);

    this.ws.on('open', () => {
      this._onOpen();
    });

    this.ws.on('message', (rawData) => {
      this._onMessage(rawData);
    });

    this.ws.on('close', (code, reason) => {
      this._onClose(code, reason);
    });

    this.ws.on('error', (err) => {
      this._onError(err);
    });
  }

  _onOpen() {
    // Inmediatamente enviar mensaje de CONNECT
    const connectMessage = {
      type: 'CONNECT',
      clientId: this.clientId
    };
    this.ws.send(JSON.stringify(connectMessage));
  }

  async _onMessage(rawData) {
    try {
      const msg = JSON.parse(rawData.toString());
      
      switch (msg.type) {
        case 'CONN_ACK': {
          this.isConnected = true;
          this.reconnectAttempts = 0;
          console.log(`[Cliente: ${this.clientId}] Conexión establecida y autenticada en el Broker.`);
          
          this._startHeartbeat();

          // Resolver la promesa de conexión si existe
          if (this.connectPromise) {
            this.connectPromise.resolve();
            this.connectPromise = null;
          }

          // Si el cliente se reconectó, volver a registrar las suscripciones existentes
          await this._restoreSubscriptions();
          break;
        }

        case 'SUB_ACK': {
          console.log(`[Cliente: ${this.clientId}] Confirmación de suscripción al tópico '${msg.topic}' recibida.`);
          break;
        }

        case 'PUB_ACK': {
          const pending = this.pendingPublishes.get(msg.correlationId);
          if (pending) {
            clearTimeout(pending.timeoutId);
            this.pendingPublishes.delete(msg.correlationId);
            pending.resolve(msg);
          }
          break;
        }

        case 'EVENT': {
          const { topic, payload, msgId } = msg;
          const sub = this.subscriptions.get(topic);
          if (sub && sub.callback) {
            try {
              // Ejecutar handler del consumidor (puede ser asíncrono)
              await Promise.resolve(sub.callback(payload, topic));
              
              // Si no lanza error, enviar ACK de regreso al Broker
              this._sendAck(msgId);
            } catch (err) {
              console.error(`[Cliente: ${this.clientId}] Error al procesar mensaje ${msgId} en '${topic}':`, err.message);
              // NOTA: Si no enviamos ACK, el broker lo reintentará tras el timeout.
            }
          } else {
            console.warn(`[Cliente: ${this.clientId}] Recibido EVENT para tópico no suscrito de forma activa: ${topic}`);
          }
          break;
        }

        case 'PONG': {
          // Heartbeat ok
          break;
        }

        case 'ERROR': {
          console.error(`[Cliente: ${this.clientId}] Error recibido del Broker:`, msg.reason);
          break;
        }

        default:
          console.warn(`[Cliente: ${this.clientId}] Tipo de mensaje desconocido del broker: ${msg.type}`);
      }
    } catch (err) {
      console.error(`[Cliente: ${this.clientId}] Error procesando mensaje de WebSocket:`, err.message);
    }
  }

  _onClose(code, reason) {
    this.isConnected = false;
    this._stopHeartbeat();
    
    // Si falló antes de completar CONNECT, rechazar la promesa
    if (this.connectPromise) {
      this.connectPromise.reject(new Error(`Conexión cerrada con código ${code}: ${reason.toString()}`));
      this.connectPromise = null;
    }

    if (!this.isForceClosed) {
      console.warn(`[Cliente: ${this.clientId}] Conexión perdida. Código: ${code}. Reintentando conectar...`);
      this._scheduleReconnect();
    } else {
      console.log(`[Cliente: ${this.clientId}] Conexión cerrada de forma explícita.`);
    }
  }

  _onError(err) {
    console.error(`[Cliente: ${this.clientId}] Error de WebSocket:`, err.message);
  }

  _scheduleReconnect() {
    if (this.reconnectTimer) return;

    this.reconnectAttempts += 1;
    // Backoff exponencial con un límite
    const delay = Math.min(1000 * Math.pow(2, this.reconnectAttempts - 1), this.maxReconnectDelay);
    console.log(`[Cliente: ${this.clientId}] Intentando reconexión #${this.reconnectAttempts} en ${delay / 1000}s...`);

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this._establishConnection();
    }, delay);
  }

  async _restoreSubscriptions() {
    if (this.subscriptions.size === 0) return;
    console.log(`[Cliente: ${this.clientId}] Restaurando ${this.subscriptions.size} suscripciones tras reconexión...`);
    for (const [topic, sub] of this.subscriptions.entries()) {
      const subscribeMsg = {
        type: 'SUBSCRIBE',
        topic,
        payload: { durable: sub.durable }
      };
      this.ws.send(JSON.stringify(subscribeMsg));
    }
  }

  _startHeartbeat() {
    this.pingInterval = setInterval(() => {
      if (this.isConnected && this.ws && this.ws.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify({ type: 'PING' }));
      }
    }, 15000); // Enviar ping cada 15 segundos
  }

  _stopHeartbeat() {
    if (this.pingInterval) {
      clearInterval(this.pingInterval);
      this.pingInterval = null;
    }
  }

  _sendAck(msgId) {
    if (this.isConnected && this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({
        type: 'ACK',
        msgId
      }));
    }
  }

  // API Pública de Operaciones

  subscribe(topic, callback, { durable = false } = {}) {
    return new Promise((resolve, reject) => {
      if (!this.isConnected || !this.ws || this.ws.readyState !== WebSocket.OPEN) {
        return reject(new Error('El cliente no está conectado al Broker'));
      }

      this.subscriptions.set(topic, { callback, durable });

      const correlationId = crypto.randomUUID();
      const subscribeMsg = {
        type: 'SUBSCRIBE',
        topic,
        correlationId,
        payload: { durable }
      };

      this.ws.send(JSON.stringify(subscribeMsg));
      resolve();
    });
  }

  unsubscribe(topic) {
    return new Promise((resolve, reject) => {
      if (!this.isConnected || !this.ws || this.ws.readyState !== WebSocket.OPEN) {
        return reject(new Error('El cliente no está conectado al Broker'));
      }

      this.subscriptions.delete(topic);

      const correlationId = crypto.randomUUID();
      const unsubscribeMsg = {
        type: 'UNSUBSCRIBE',
        topic,
        correlationId
      };

      this.ws.send(JSON.stringify(unsubscribeMsg));
      resolve();
    });
  }

  publish(topic, payload, timeoutMs = 5000) {
    return new Promise((resolve, reject) => {
      if (!this.isConnected || !this.ws || this.ws.readyState !== WebSocket.OPEN) {
        return reject(new Error('El cliente no está conectado al Broker'));
      }

      const correlationId = crypto.randomUUID();
      const publishMsg = {
        type: 'PUBLISH',
        topic,
        correlationId,
        payload
      };

      // Configurar timeout en el lado del productor si el broker no responde
      const timeoutId = setTimeout(() => {
        if (this.pendingPublishes.has(correlationId)) {
          this.pendingPublishes.delete(correlationId);
          reject(new Error(`Timeout esperando confirmación (PUB_ACK) del Broker para el tópico '${topic}'`));
        }
      }, timeoutMs);

      this.pendingPublishes.set(correlationId, { resolve, reject, timeoutId });
      this.ws.send(JSON.stringify(publishMsg));
    });
  }

  disconnect() {
    this.isForceClosed = true;
    this._stopHeartbeat();
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      this.ws.close();
    }
  }
}

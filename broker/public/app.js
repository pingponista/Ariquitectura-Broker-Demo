// Configuración de conexión principal del Dashboard
const brokerHost = window.location.host;
const wsUrl = (window.location.protocol === 'https:' ? 'wss://' : 'ws://') + brokerHost;

let dashboardSocket = null;
const simulatedConsumers = new Map(); // clientId -> ConsumerInstance

// Iniciar conexión del Dashboard
function initDashboard() {
  dashboardSocket = new WebSocket(wsUrl);

  dashboardSocket.onopen = () => {
    document.getElementById('broker-status-dot').className = 'pulse-dot green';
    document.getElementById('broker-status-text').innerText = 'Conectado al Broker';
    logConsole('Conectado al Broker en modo Monitor.', 'connect');

    // Registrarse como Dashboard para recibir STATE_UPDATE
    dashboardSocket.send(JSON.stringify({
      type: 'CONNECT',
      clientId: 'dashboard-monitor-' + Math.floor(Math.random() * 1000),
      role: 'dashboard'
    }));
  };

  dashboardSocket.onmessage = (event) => {
    try {
      const data = JSON.parse(event.data);
      if (data.type === 'STATE_UPDATE') {
        updateDashboardUI(data);
      } else if (data.type === 'CONN_ACK') {
        logConsole('Autenticación de Monitor aceptada.', 'system');
      } else if (data.type === 'ERROR') {
        logConsole('Error del Broker: ' + data.reason, 'disconnect');
      }
    } catch (err) {
      console.error('Error parseando mensaje:', err);
    }
  };

  dashboardSocket.onclose = () => {
    document.getElementById('broker-status-dot').className = 'pulse-dot red';
    document.getElementById('broker-status-text').innerText = 'Desconectado del Broker';
    logConsole('Conexión con el Broker perdida. Reconectando en 3s...', 'disconnect');
    setTimeout(initDashboard, 3000);
  };
}

// Actualizar la interfaz de usuario con el estado del Broker
function updateDashboardUI(state) {
  const { activeClients, subscriptions, durableSubscriptions, offlineQueues, totalPublished } = state;

  // Actualizar contadores
  document.getElementById('stat-active-clients').innerText = activeClients.length;
  document.getElementById('stat-topics').innerText = Object.keys(subscriptions).length;
  
  const totalQueued = Object.values(offlineQueues).reduce((sum, count) => sum + count, 0);
  document.getElementById('stat-queued-messages').innerText = totalQueued;
  document.getElementById('stat-total-published').innerText = totalPublished;

  // Actualizar tabla de Clientes Conectados
  const tbodyClients = document.querySelector('#table-clients tbody');
  tbodyClients.innerHTML = '';
  
  if (activeClients.length === 0) {
    tbodyClients.innerHTML = `<tr><td colspan="3" class="empty-state">No hay clientes conectados</td></tr>`;
  } else {
    activeClients.forEach(cId => {
      let role = 'cliente';
      if (cId.startsWith('producer-') || cId === 'prod-docker') role = 'producer';
      else if (cId.startsWith('consumer-') || cId === 'cons-duradero' || cId === 'cons-temporal' || simulatedConsumers.has(cId)) role = 'consumer';
      else if (cId.startsWith('dashboard-monitor-')) role = 'dashboard';

      const topics = [];
      Object.entries(subscriptions).forEach(([topic, clients]) => {
        if (clients.includes(cId)) {
          const isDurable = durableSubscriptions[cId] && durableSubscriptions[cId].includes(topic);
          topics.push(`${topic}${isDurable ? ' (D)' : ''}`);
        }
      });

      const row = document.createElement('tr');
      row.innerHTML = `
        <td><strong>${cId}</strong></td>
        <td>
          <span class="pulse-dot green" style="width:8px; height:8px;"></span> Activo
          <span class="client-role-badge ${role}">${role}</span>
        </td>
        <td>${topics.length > 0 ? topics.join(', ') : '<span style="color:#64748b;">Ninguno</span>'}</td>
      `;
      tbodyClients.appendChild(row);
    });
  }

  // Actualizar tabla de Colas Offline
  const tbodyQueues = document.querySelector('#table-queues tbody');
  tbodyQueues.innerHTML = '';

  const offlineEntries = Object.entries(offlineQueues).filter(([_, count]) => count > 0);
  if (offlineEntries.length === 0) {
    tbodyQueues.innerHTML = `<tr><td colspan="3" class="empty-state">No hay colas offline activas</td></tr>`;
  } else {
    offlineEntries.forEach(([cId, count]) => {
      const topics = durableSubscriptions[cId] ? Array.from(durableSubscriptions[cId]).join(', ') : 'Ninguno';
      const row = document.createElement('tr');
      row.innerHTML = `
        <td><strong>${cId}</strong></td>
        <td>${topics}</td>
        <td><span class="badge neon-purple">${count} mensajes</span></td>
      `;
      tbodyQueues.appendChild(row);
    });
  }
}

// Navegación de Pestañas en el Simulador
function switchTab(type) {
  document.getElementById('tab-btn-consumer').className = `tab-btn ${type === 'consumer' ? 'active' : ''}`;
  document.getElementById('tab-btn-producer').className = `tab-btn ${type === 'producer' ? 'active' : ''}`;
  
  if (type === 'consumer') {
    document.getElementById('tab-consumer').classList.remove('hidden');
    document.getElementById('tab-producer').classList.add('hidden');
  } else {
    document.getElementById('tab-consumer').classList.add('hidden');
    document.getElementById('tab-producer').classList.remove('hidden');
  }
}

// Escribir logs en la consola del Dashboard
function logConsole(message, type = 'system') {
  const consoleOutput = document.getElementById('console-output');
  const logLine = document.createElement('div');
  logLine.className = `log-line ${type}`;
  
  const timestamp = new Date().toLocaleTimeString();
  logLine.innerText = `[${timestamp}] ${message}`;
  
  consoleOutput.appendChild(logLine);
  consoleOutput.scrollTop = consoleOutput.scrollHeight;
}

function clearConsole() {
  const consoleOutput = document.getElementById('console-output');
  consoleOutput.innerHTML = '<div class="log-line system">[Sistema] Consola limpiada. Monitoreando...</div>';
}

// Clase para simular un Consumidor de forma interactiva en la web
class SimulatedConsumerInstance {
  constructor(clientId, topic, isDurable, isAutoAck) {
    this.clientId = clientId;
    this.topic = topic;
    this.isDurable = isDurable;
    this.isAutoAck = isAutoAck;
    this.socket = null;
    this.isConnected = false;
    this.cardElement = null;
    this.logElement = null;
  }

  createUI() {
    const container = document.getElementById('instances-container');
    
    // Remover placeholder si es el primero
    const emptyState = container.querySelector('.empty-state');
    if (emptyState) emptyState.remove();

    const card = document.createElement('div');
    card.className = 'instance-card';
    card.id = `card-${this.clientId}`;
    card.innerHTML = `
      <div class="instance-header">
        <div class="instance-info">
          <div class="instance-title">
            <span class="pulse-dot green" id="dot-${this.clientId}"></span>
            <span>${this.clientId}</span>
            <span class="client-role-badge consumer" style="margin-left:4px;">Web Consumer</span>
            ${this.isDurable ? '<span class="badge neon-purple" style="font-size:8px; padding:2px 6px;">Duradera</span>' : ''}
          </div>
          <div class="instance-topic">Suscrito a: <strong>${this.topic}</strong></div>
        </div>
        <div class="instance-actions">
          <button class="btn-action disconnect" id="btn-toggle-${this.clientId}" onclick="toggleConsumerConnection('${this.clientId}')">Desconectar</button>
        </div>
      </div>
      <div class="instance-logs" id="logs-${this.clientId}">
        <div class="instance-log-line system">Instancia iniciada. Conectando al broker...</div>
      </div>
    `;
    
    container.insertBefore(card, container.firstChild);
    this.cardElement = card;
    this.logElement = card.querySelector(`.instance-logs`);
  }

  connect() {
    this.logInstance('Estableciendo conexión...', 'system');
    this.socket = new WebSocket(wsUrl);

    this.socket.onopen = () => {
      this.isConnected = true;
      document.getElementById(`dot-${this.clientId}`).className = 'pulse-dot green';
      document.getElementById(`btn-toggle-${this.clientId}`).className = 'btn-action disconnect';
      document.getElementById(`btn-toggle-${this.clientId}`).innerText = 'Desconectar';
      
      this.logInstance('Conexión WebSocket abierta. Enviando CONNECT...', 'system');

      // Enviar CONNECT
      this.socket.send(JSON.stringify({
        type: 'CONNECT',
        clientId: this.clientId
      }));
    };

    this.socket.onmessage = async (event) => {
      try {
        const msg = JSON.parse(event.data);
        
        if (msg.type === 'CONN_ACK') {
          this.logInstance('Conexión autorizada por Broker. Enviando SUBSCRIBE...', 'system');
          // Enviar SUBSCRIBE
          this.socket.send(JSON.stringify({
            type: 'SUBSCRIBE',
            topic: this.topic,
            payload: { durable: this.isDurable }
          }));
        } 
        
        else if (msg.type === 'SUB_ACK') {
          this.logInstance(`Suscripción confirmada en tópico '${msg.topic}'`, 'system');
        } 
        
        else if (msg.type === 'EVENT') {
          const { topic, payload, msgId } = msg;
          this.logInstance(`MENSAJE recibido: ${JSON.stringify(payload)}`, 'received');
          
          if (this.isAutoAck) {
            // Auto ACK
            await new Promise(r => setTimeout(r, 600));
            this.sendAck(msgId);
          } else {
            // Manual ACK: Añadir fila con botón
            this.addManualAckRow(msgId);
          }
        }
        
        else if (msg.type === 'ERROR') {
          this.logInstance('Error del Broker: ' + msg.reason, 'disconnect');
        }
      } catch (err) {
        console.error(err);
      }
    };

    this.socket.onclose = () => {
      this.isConnected = false;
      document.getElementById(`dot-${this.clientId}`).className = 'pulse-dot red';
      document.getElementById(`btn-toggle-${this.clientId}`).className = 'btn-action connect';
      document.getElementById(`btn-toggle-${this.clientId}`).innerText = 'Reconectar';
      this.logInstance('Conexión cerrada.', 'system');
    };
  }

  sendAck(msgId) {
    if (this.socket && this.socket.readyState === WebSocket.OPEN) {
      this.socket.send(JSON.stringify({
        type: 'ACK',
        msgId
      }));
      this.logInstance(`ACK enviado para mensaje '${msgId}'`, 'ack-done');
    }
  }

  addManualAckRow(msgId) {
    const row = document.createElement('div');
    row.className = 'instance-log-line ack-pending';
    row.id = `ack-row-${msgId}`;
    row.innerHTML = `
      <span>Requiere ACK (msgId: ${msgId.substring(0, 8)}...)</span>
      <button class="btn-ack-manual" onclick="manualAck('${this.clientId}', '${msgId}')">ACK</button>
    `;
    this.logElement.appendChild(row);
    this.logElement.scrollTop = this.logElement.scrollHeight;
  }

  disconnect() {
    if (this.socket) {
      this.socket.close();
    }
  }

  logInstance(message, type = 'system') {
    if (!this.logElement) return;
    const logLine = document.createElement('div');
    logLine.className = `instance-log-line ${type}`;
    logLine.innerText = `[${new Date().toLocaleTimeString()}] ${message}`;
    this.logElement.appendChild(logLine);
    this.logElement.scrollTop = this.logElement.scrollHeight;
  }
}

// Crear un nuevo consumidor desde el formulario
function createSimulatedConsumer(event) {
  event.preventDefault();
  const id = document.getElementById('cons-id').value.trim();
  const topic = document.getElementById('cons-topic').value.trim();
  const durable = document.getElementById('cons-durable').checked;
  const autoAck = document.getElementById('cons-auto-ack').checked;

  if (simulatedConsumers.has(id)) {
    alert('Ya existe un consumidor simulado con este Client ID');
    return;
  }

  const consumer = new SimulatedConsumerInstance(id, topic, durable, autoAck);
  simulatedConsumers.set(id, consumer);
  
  consumer.createUI();
  consumer.connect();

  logConsole(`Consumidor simulado '${id}' creado para tópico '${topic}'.`, 'system');
  document.getElementById('cons-id').value = '';
}

// Conectar/Desconectar manualmente un consumidor simulado
function toggleConsumerConnection(clientId) {
  const consumer = simulatedConsumers.get(clientId);
  if (!consumer) return;

  if (consumer.isConnected) {
    consumer.disconnect();
  } else {
    consumer.connect();
  }
}

// Enviar un ACK manual para un mensaje específico
function manualAck(clientId, msgId) {
  const consumer = simulatedConsumers.get(clientId);
  if (!consumer) return;

  consumer.sendAck(msgId);
  const ackRow = document.getElementById(`ack-row-${msgId}`);
  if (ackRow) {
    ackRow.className = 'instance-log-line ack-done';
    ackRow.innerHTML = `[${new Date().toLocaleTimeString()}] ACK manual enviado para msgId: ${msgId.substring(0,8)}...`;
  }
}

// Publicar un mensaje desde el formulario del productor
function publishSimulatedMessage(event) {
  event.preventDefault();
  const prodId = document.getElementById('prod-id').value.trim();
  const topic = document.getElementById('prod-topic').value.trim();
  const payloadRaw = document.getElementById('prod-payload').value.trim();

  let payload = payloadRaw;
  try {
    // Intentar parsear como JSON por si el usuario inserta un objeto
    payload = JSON.parse(payloadRaw);
  } catch (e) {
    // Si falla, se envía como string plano
  }

  logConsole(`Productor '${prodId}' intentando publicar en '${topic}'...`, 'publish');

  // Crear conexión temporal de WebSocket para publicar
  const tempSocket = new WebSocket(wsUrl);

  tempSocket.onopen = () => {
    // 1. Enviar CONNECT
    tempSocket.send(JSON.stringify({
      type: 'CONNECT',
      clientId: prodId
    }));
  };

  tempSocket.onmessage = (evt) => {
    try {
      const msg = JSON.parse(evt.data);
      if (msg.type === 'CONN_ACK') {
        // 2. Enviar PUBLISH tras estar conectados
        const correlationId = 'pub-' + Math.floor(Math.random() * 100000);
        tempSocket.send(JSON.stringify({
          type: 'PUBLISH',
          topic: topic,
          correlationId: correlationId,
          payload: payload
        }));
      } else if (msg.type === 'PUB_ACK') {
        logConsole(`Confirmación de envío (PUB_ACK) recibida con éxito del Broker para tópico '${topic}'.`, 'ack');
        tempSocket.close();
      } else if (msg.type === 'ERROR') {
        logConsole(`Error al publicar: ${msg.reason}`, 'disconnect');
        tempSocket.close();
      }
    } catch (err) {
      console.error(err);
      tempSocket.close();
    }
  };

  tempSocket.onerror = (err) => {
    logConsole(`Error de red al publicar.`, 'disconnect');
  };

  document.getElementById('prod-payload').value = '';
}

// Iniciar al cargar
window.onload = () => {
  initDashboard();
  // Asignar IDs por defecto aleatorios para facilitar pruebas
  document.getElementById('cons-id').value = 'web-consumer-' + Math.floor(Math.random() * 100);
  document.getElementById('prod-id').value = 'web-producer-' + Math.floor(Math.random() * 100);
  document.getElementById('prod-payload').value = 'Hola desde el dashboard!';
};

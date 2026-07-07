import { BrokerClient } from './BrokerClient.js';

// Configuración por argumentos CLI
const args = process.argv.slice(2);
const getArg = (flag, defaultValue) => {
  const index = args.indexOf(flag);
  if (index !== -1 && index + 1 < args.length) return args[index + 1];
  return defaultValue;
};

const clientId = getArg('--id', `producer-${Math.floor(Math.random() * 1000)}`);
const topic = getArg('--topic', 'universidad/avisos');
const intervalMs = parseInt(getArg('--interval', '3000'), 10);
const brokerUrl = getArg('--url', 'ws://localhost:8080');

console.log(`[Productor] Iniciando con ID: ${clientId}, publicando en el tópico: '${topic}'`);

const client = new BrokerClient({ url: brokerUrl, clientId });

async function start() {
  try {
    await client.connect();
    
    let messageCounter = 1;
    
    setInterval(async () => {
      if (!client.isConnected) {
        console.log('[Productor] Esperando reconexión al Broker para publicar...');
        return;
      }
      
      const payload = {
        contador: messageCounter++,
        timestamp: new Date().toISOString(),
        texto: `Mensaje número ${messageCounter - 1} del productor ${clientId}`
      };

      console.log(`[Productor] Publicando mensaje #${payload.contador} en tópico '${topic}'...`);
      
      try {
        const startTime = Date.now();
        // Espera confirmación del broker
        await client.publish(topic, payload);
        const duration = Date.now() - startTime;
        console.log(`[Productor] Confirmación (PUB_ACK) recibida con éxito del Broker en ${duration}ms.`);
      } catch (err) {
        console.error(`[Productor] Error al publicar o timeout:`, err.message);
      }
    }, intervalMs);

  } catch (err) {
    console.error('[Productor] Error al conectar con el Broker:', err.message);
  }
}

start();

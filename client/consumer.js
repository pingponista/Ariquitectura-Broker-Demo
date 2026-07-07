import { BrokerClient } from './BrokerClient.js';

// Configuración por argumentos CLI
const args = process.argv.slice(2);
const getArg = (flag, defaultValue) => {
  const index = args.indexOf(flag);
  if (index !== -1 && index + 1 < args.length) return args[index + 1];
  return defaultValue;
};
const hasFlag = (flag) => args.includes(flag);

const clientId = getArg('--id', `consumer-${Math.floor(Math.random() * 1000)}`);
const topic = getArg('--topic', 'universidad/avisos');
const isDurable = hasFlag('--durable');
const brokerUrl = getArg('--url', 'ws://localhost:8080');

console.log(`[Consumidor] Iniciando con ID: ${clientId}, Suscripción a tópico: '${topic}', Duradera: ${isDurable}`);

const client = new BrokerClient({ url: brokerUrl, clientId });

async function start() {
  try {
    await client.connect();

    // Registrar callback de mensajes
    await client.subscribe(topic, async (payload, topicName) => {
      console.log(`[Consumidor: ${clientId}] -> NUEVO MENSAJE recibido en '${topicName}'`);
      console.log(JSON.stringify(payload, null, 2));
      
      // Simular procesamiento del mensaje
      const processingTime = 500; // 500ms
      await new Promise(resolve => setTimeout(resolve, processingTime));
      
      console.log(`[Consumidor: ${clientId}] -> Procesado con éxito. Enviando ACK al Broker.`);
    }, { durable: isDurable });

    console.log(`[Consumidor: ${clientId}] Suscrito con éxito.`);
  } catch (err) {
    console.error('[Consumidor] Error al conectar o suscribir:', err.message);
  }
}

start();

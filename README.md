# Custom Distributed Message Broker & Dashboard (Node.js & WebSockets)

Este proyecto consiste en una implementación desde cero de un **Broker de Mensajes Distribuido** y un **Dashboard de Monitoreo Interactivo** utilizando Node.js nativo y WebSockets (`ws`). Está diseñado para simular patrones arquitectónicos de sistemas de mensajería empresarial (como RabbitMQ o Apache Kafka) sin depender de librerías o brokers preexistentes.

El proyecto es ideal para entornos universitarios de alta exigencia académica y profesional en Arquitectura de Software y Sistemas Distribuidos.

---

## 🚀 Características Arquitectónicas Clave

1. **Protocolo de Mensajería sobre WebSockets (JSON-Based):**
   Implementa un protocolo ligero y tipado de tramas estructuradas en formato JSON para el intercambio de datos entre productores, consumidores, brokers y monitores.
2. **Suscripciones Duraderas (Durable Subscriptions):**
   Si un consumidor con suscripción duradera (`durable: true`) se desconecta, el Broker mantiene su registro activo en memoria y encola todos los mensajes entrantes en una **cola offline** dedicada. Al reconectarse el cliente con su `clientId` original, el Broker realiza un vaciado (*flush*) entregando todos los mensajes acumulados en orden FIFO (*First-In, First-Out*).
3. **Confirmación de Doble Vía (ACK System):**
   * **Productor -> Broker (PUB_ACK):** El productor publica un mensaje y recibe una confirmación inmediata (`PUB_ACK`) cuando el Broker ha recibido e ingresado el mensaje a la cola de distribución.
   * **Broker -> Consumidor (EVENT & ACK):** Cuando el Broker entrega un mensaje (`EVENT`) a un consumidor, inicia un temporizador de confirmación (*ACK Timeout*, 5 segundos). Si el consumidor no procesa con éxito el mensaje y devuelve un `ACK` antes de que expire el tiempo, el Broker reintenta el envío (hasta 3 veces). Si se superan los reintentos, el Broker asume que el cliente es inactivo y aborta la conexión.
4. **Dashboard Web Unificado (HTTP + WS):**
   El servidor del Broker comparte su puerto de escucha para hospedar tanto el servidor de WebSockets como un servidor HTTP de archivos estáticos. A través de este se sirve un Dashboard con diseño premium en tiempo real y un simulador de clientes integrado.

---

## 📁 Estructura del Proyecto

```text
├── broker/
│   ├── Dockerfile         # Dockerfile para contenedor del Broker
│   ├── index.js           # Servidor unificado del Broker (HTTP + WebSocket)
│   └── public/            # Archivos estáticos del Dashboard Web
│       ├── index.html     # Estructura del Dashboard y Simulador
│       ├── style.css      # Estilos profesionales (Dark Neon Glassmorphism)
│       └── app.js         # Lógica del Dashboard y simulador de clientes
├── client/
│   ├── BrokerClient.js    # SDK/Librería Cliente con auto-reconexión y promesas
│   ├── Dockerfile.consumer# Dockerfile para cliente Consumidor CLI
│   ├── Dockerfile.producer# Dockerfile para cliente Productor CLI
│   ├── consumer.js        # Script de ejecución del Consumidor CLI
│   └── producer.js        # Script de ejecución del Productor CLI
├── docker-compose.yml     # Orquestación de contenedores del ecosistema
├── package.json           # Dependencias y scripts del proyecto
├── .gitignore             # Exclusión de node_modules y logs en Git
└── README.md              # Documentación técnica del proyecto
```

---

## 🛠️ Instrucciones de Ejecución

### Requisitos Previos
* Tener instalado **Docker** y **Docker Compose**.
* *(Opcional)* **Node.js** v20 o superior instalado localmente si prefieres correrlo sin Docker.

---

### Método A: Ejecución con Docker Compose (Recomendado)

1. **Construir y levantar el ecosistema completo:**
   En la raíz del proyecto, ejecuta el siguiente comando:
   ```bash
   docker-compose up --build
   ```
   *Esto levantará el Broker (puerto host `8085`), un productor simulado y dos consumidores independientes (uno temporal y uno duradero).*

2. **Acceder al Dashboard Web:**
   Abre tu navegador web e ingresa a:
   [**http://localhost:8085**](http://localhost:8085)

---

### Método B: Ejecución Local (Sin Docker)

1. **Instalar dependencias del proyecto:**
   ```bash
   npm install
   ```
2. **Iniciar el Servidor Broker:**
   ```bash
   # Por defecto escuchará en el puerto 8080, puedes cambiarlo con la variable PORT
   $env:PORT=8086; npm run broker     # En Windows PowerShell
   # O simplemente:
   npm run broker
   ```
3. **Ejecutar un Consumidor (CLI):**
   Abre una nueva terminal y ejecuta:
   ```bash
   # Suscripción duradera al tópico 'deportes'
   node client/consumer.js --url ws://localhost:8080 --id cliente-durable-1 --topic deportes --durable
   ```
4. **Ejecutar un Productor (CLI):**
   Abre otra terminal y ejecuta:
   ```bash
   node client/producer.js --url ws://localhost:8080 --id productor-1 --topic deportes --interval 3000
   ```

---

## 🧪 Guía de Pruebas y Validación de Funcionalidad

El **Dashboard Web** integrado incluye un simulador de clientes completo que permite validar todo el comportamiento sin tocar la terminal. Sin embargo, para probar el flujo de contenedores de Docker Compose, puedes usar los siguientes pasos:

### Caso de Prueba: Validación de Suscripciones Duraderas (Durable Offline Queues)

1. **Monitorea los logs de Docker Compose** en tu terminal. Verás al productor enviando mensajes y a ambos consumidores (`cons-duradero` y `cons-temporal`) recibiéndolos y enviando confirmaciones `ACK`.
2. **Desconecta a ambos consumidores** deteniendo sus contenedores:
   ```bash
   docker stop tarea-4-consumer-durable-1
   docker stop tarea-4-consumer-temp-1
   ```
3. **Observa el comportamiento del Broker:**
   * El Broker detectará las desconexiones.
   * A medida que el productor publica nuevos mensajes, el Broker imprimirá logs informando que está encolando los mensajes para `cons-duradero` en su cola offline.
   * Los mensajes correspondientes a `cons-temporal` serán descartados por no tener una suscripción duradera activa.
4. **Reconecta los contenedores:**
   ```bash
   docker start tarea-4-consumer-durable-1
   docker start tarea-4-consumer-temp-1
   ```
5. **Verificación final:**
   * `cons-duradero` recibirá al instante todos los mensajes acumulados durante su desconexión en orden correlativo, enviando sus ACKs correspondientes.
   * `cons-temporal` se conectará pero no recibirá nada del historial offline; solo procesará mensajes nuevos a partir de su conexión.

---

## 📚 Fundamentos Teóricos y Literatura de Arquitectura Usada

El desarrollo de este sistema está basado en principios consolidados de arquitectura de mensajería y patrones de integración distribuidos. Se utilizaron las siguientes fuentes bibliográficas como referencia técnica:

1. **Enterprise Integration Patterns (EIP)** - *Gregor Hohpe & Bobby Woolf*
   * **Message Broker (Canal de Mensajería):** Estructura central que desacopla a los productores de los consumidores, enrutando mensajes de forma dinámica.
   * **Publish-Subscribe Channel:** Lógica de enrutamiento basada en tópicos, donde múltiples consumidores reciben copias del mismo mensaje publicado en un tópico de interés.
   * **Durable Subscriber (Suscriptor Duradero):** Mecanismo de persistencia de suscripciones que preserva los mensajes que se publican mientras el suscriptor está inactivo.
   * **Message Acknowledgment (Confirmación de Mensaje):** Patrón de confiabilidad para garantizar que un mensaje se considere entregado únicamente cuando el receptor final envía una señal explícita de procesamiento exitoso.

2. **Designing Data-Intensive Applications** - *Martin Kleppmann*
   * **Capítulo 11: Stream Processing (Message Brokers):** Análisis de diferencias estructurales entre brokers basados en logs de confirmación (tipo Kafka) y brokers basados en colas individuales y ACKs con ciclos de reintento (tipo AMQP/RabbitMQ), en el cual se inspira este diseño nativo en memoria.

3. **Reactive Messaging Patterns with the Actor Model** - *Vaughn Vernon*
   * **Delivery Guarantees (Garantías de Entrega):** Conceptos de entrega de mensajes de tipo *At-Least-Once* mediante el uso de sumas de verificación, acuses de recibo (ACKs), temporizadores de reintento y políticas de descarte por límite de fallos de red.

4. **RFC 6455 - The WebSocket Protocol** - *Internet Engineering Task Force (IETF)*
   * Especificación técnica del protocolo duplex bidireccional sobre conexiones TCP persistentes, el cual provee la infraestructura de comunicación de baja latencia utilizada por la librería `ws`.

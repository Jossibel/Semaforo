// Simulador de los sensores de tráfico de las intersecciones.
// Cada 5 segundos publica por MQTT el número de vehículos que esperan en cada intersección.
// Tópico: trafico/interseccion/{id}   Mensaje: {"vehiculos": 23}
// RabbitMQ (plugin MQTT) lo pasa al exchange amq.topic con la clave trafico.interseccion.{id}

const mqtt = require('mqtt');

const URL = process.env.MQTT_URL || 'mqtt://localhost:1883';
const NODOS = (process.env.NODOS || '1,2,3,4').split(',').map(n => n.trim());
const INTERVALO_MS = Number(process.env.INTERVALO_MS || 5000);

const cliente = mqtt.connect(URL, {
  username: process.env.MQTT_USER || 'admin',
  password: process.env.MQTT_PASS || 'admin',
  reconnectPeriod: 2000,
});

// cada intersección arranca con un tráfico distinto y va subiendo o bajando de a poco
const vehiculos = {};
NODOS.forEach((id, i) => { vehiculos[id] = 10 + i * 8; });

function siguienteValor(actual) {
  const cambio = Math.floor(Math.random() * 11) - 5; // entre -5 y +5
  return Math.max(0, Math.min(80, actual + cambio));
}

function publicar() {
  NODOS.forEach(id => {
    vehiculos[id] = siguienteValor(vehiculos[id]);
    const topico = `trafico/interseccion/${id}`;
    cliente.publish(topico, JSON.stringify({ vehiculos: vehiculos[id] }), { qos: 1 });
  });
  console.log(new Date().toLocaleTimeString(), 'publicado', JSON.stringify(vehiculos));
}

cliente.on('connect', () => {
  console.log('Conectado al broker MQTT en', URL);
  publicar();
  setInterval(publicar, INTERVALO_MS);
});

cliente.on('error', err => console.log('Error MQTT:', err.message));

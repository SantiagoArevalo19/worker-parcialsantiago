const express   = require('express');
const cors      = require('cors');
const WebSocket = require('ws');
const path      = require('path');

const app = express();


const PORT       = process.argv[2] || 4000;
const PUBLIC_URL = process.argv[3];

if (!PUBLIC_URL) {
    console.error('Uso: node index.js <PUERTO> <URL_NGROK>');
    process.exit(1);
}


const PULSE_INTERVAL = 3000; // 3s


const id = 'worker-SantiagoAre-55223045';


let coordinators            = [];
let currentCoordinatorIndex = 0;
let ws                      = null;
let pulseInterval           = null;
let isConnecting            = false;
let retryDelay              = 2000;

const capabilities = ['http_fetch', 'stats_compute', 'string_reverse'];
let currentLoad = 0.1;

const taskLog = [];
function logTask(entry) {
    taskLog.unshift({ ...entry, timestamp: Date.now() });
    if (taskLog.length > 50) taskLog.pop();
}


app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));


function toWsUrl(url) {
    if (!url) return url;
    return url.replace(/^https:\/\//, 'wss://').replace(/^http:\/\//, 'ws://');
}

function getCurrentCoordinator() {
    return coordinators[currentCoordinatorIndex] || null;
}

function send(obj) {
    if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(obj));
    }
}


function connect() {
    if (ws && ws.readyState === WebSocket.OPEN) return;
    if (isConnecting) return;

    const coordinatorUrl = getCurrentCoordinator();

    if (!coordinatorUrl) {
        console.log(`[${id}] Sin coordinadores. Agrega uno desde la UI.`);
        return;
    }

    const wsUrl = toWsUrl(coordinatorUrl);
    console.log(`[${id}] Conectando a ${wsUrl}`);

    isConnecting = true;
    ws = new WebSocket(wsUrl);

    ws.on('open', () => {
        isConnecting = false;
        retryDelay   = 2000;
        console.log(`[${id}] ✅ Conectado a ${wsUrl}`);
        register();
        startPulse();
    });

    ws.on('message', async (msg) => {
        try {
            const data = JSON.parse(msg.toString());
            await handleMessage(data);
        } catch (err) {
            console.error(`[${id}] Error parseando mensaje:`, err.message);
        }
    });

    ws.on('close', () => {
        isConnecting = false;
        stopPulse();
        console.log(`[${id}] Conexión cerrada. Reconectando en ${retryDelay}ms...`);
        setTimeout(() => {
            retryDelay = Math.min(retryDelay * 2, 30000);
            if (coordinators.length > 1) {
                currentCoordinatorIndex =
                    (currentCoordinatorIndex + 1) % coordinators.length;
            }
            connect();
        }, retryDelay);
    });

    ws.on('error', (err) => {
        isConnecting = false;
        console.error(`[${id}] Error WS:`, err.message);
    });
}


async function handleMessage(data) {
    const { type } = data;

    if (type === 'redirect') {
        const d = data.data || {};
        const leaderUrl =
            d.leaderUrl || d.url || d.leader?.url || d.leaderURL || d.redirectUrl;

        console.log(`[${id}] Redirect recibido:`, JSON.stringify(d));

        if (!leaderUrl) {
            console.warn(`[${id}] ⚠️ Redirect sin URL válida, ignorando`);
            return;
        }

        console.log(`[${id}] ➡️ Redirigiendo al líder: ${leaderUrl}`);

        if (!coordinators.includes(leaderUrl)) coordinators.push(leaderUrl);
        currentCoordinatorIndex = coordinators.indexOf(leaderUrl);

        if (ws) ws.close();
        return;
    }

    if (type === 'task-assign') {
        await handleTask(data.data);
        return;
    }

    if (type === 'error') {
        console.error(`[${id}] Error del coordinador:`, data.data?.message);
        return;
    }

    console.log(`[${id}] Mensaje ignorado: ${type}`);
}


function register() {
    send({ type: 'register', data: { id, url: PUBLIC_URL, capabilities } });
    console.log(`[${id}] 📋 Register enviado`);
}


function startPulse() {
    stopPulse();
    pulseInterval = setInterval(() => {
        if (!ws || ws.readyState !== WebSocket.OPEN) return;
        send({ type: 'pulse', data: { id, load: currentLoad } });
    }, PULSE_INTERVAL);
}

function stopPulse() {
    if (pulseInterval) { clearInterval(pulseInterval); pulseInterval = null; }
}


async function handleTask(task) {
    const { taskId, type, payload } = task;
    console.log(`[${id}] 📥 Tarea: ${taskId} (${type})`);

   
    logTask({ taskId, type, payload, direction: 'received', status: 'processing', result: null, error: null });

    try {
        let result;

        switch (type) {

            case 'http_fetch': {
                const { url } = payload;
                if (!url) throw new Error('Se requiere el campo "url"');
                const response = await fetch(url);
                const bodyText = await response.text();
                let body;
                try   { body = JSON.parse(bodyText); }
                catch { body = bodyText; }
                result = { status: response.status, body };
                break;
            }

            case 'stats_compute': {
                const { numbers } = payload;
                if (!Array.isArray(numbers) || numbers.length === 0)
                    throw new Error('Se requiere un array de números no vacío');
                if (!numbers.every(n => typeof n === 'number' && !isNaN(n)))
                    throw new Error('Todos los elementos deben ser números válidos');
                const sum = numbers.reduce((a, b) => a + b, 0);
                result = { mean: sum / numbers.length, min: Math.min(...numbers), max: Math.max(...numbers) };
                break;
            }

            case 'string_reverse': {
                const { text } = payload;
                if (typeof text !== 'string')
                    throw new Error('Se requiere el campo "text" de tipo string');
                result = { reversed: text.split('').reverse().join('') };
                break;
            }

            default:
                throw new Error(`Capacidad no soportada: "${type}"`);
        }

        
        const entry = taskLog.find(t => t.taskId === taskId);
        if (entry) { entry.status = 'ok'; entry.result = result; }

        sendTaskResult(taskId, 'ok', result);
        console.log(`[${id}] Tarea ${taskId} completada`);

    } catch (error) {
        
        const entry = taskLog.find(t => t.taskId === taskId);
        if (entry) { entry.status = 'error'; entry.error = error.message; }

        sendTaskResult(taskId, 'error', null, error.message);
        console.error(`[${id}]  Tarea ${taskId} falló: ${error.message}`);
    }
}


function sendTaskResult(taskId, status, result = null, error = null) {
    // Registrar resultado enviado
    logTask({ taskId, direction: 'sent', status, result, error, type: 'task-result' });
    send({ type: 'task-result', data: { taskId, status, result, error } });
}


app.get('/status', (req, res) => {
    res.json({
        id,
        currentCoordinator: getCurrentCoordinator(),
        coordinators,
        connected: ws?.readyState === WebSocket.OPEN,
        time:      Date.now(),
        load:      currentLoad,
        capabilities
    });
});

app.get('/tasks', (req, res) => {
    res.json(taskLog);
});

app.post('/change-coordinator', (req, res) => {
    const { newCoordinatorUrl } = req.body;
    if (!newCoordinatorUrl)
        return res.status(400).json({ error: 'URL requerida' });

    if (!coordinators.includes(newCoordinatorUrl))
        coordinators.push(newCoordinatorUrl);

    currentCoordinatorIndex = coordinators.indexOf(newCoordinatorUrl);

    if (ws && ws.readyState === WebSocket.OPEN) {
        ws.close();
    } else {
        isConnecting = false;
        connect();
    }

    res.json({ ok: true });
});

app.post('/add-backup', (req, res) => {
    const { backupUrl } = req.body;
    if (!backupUrl)
        return res.status(400).json({ error: 'URL requerida' });

    if (!coordinators.includes(backupUrl))
        coordinators.push(backupUrl);

    res.json({ ok: true, coordinators });
});


app.listen(PORT, () => {
    console.log(`\n🟢 Worker [${id}]`);
    console.log(`   Puerto  : http://localhost:${PORT}`);
    console.log(`   Público : ${PUBLIC_URL}`);
    console.log(`\n   Agrega el coordinador desde la UI(Gestion)en http://localhost:${PORT}\n`);
});
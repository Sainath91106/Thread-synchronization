/**
 * Producer-Consumer Simulation Logic
 * 
 * Implements:
 * - Semaphores (Counting)
 * - Mutex (Binary Semaphore)
 * - Circular Buffer
 * - Producer/Consumer "Threads" (Async functions)
 */

// --- Synchronization Primitives ---

class Semaphore {
    constructor(initialCount) {
        this.count = initialCount;
        this.queue = [];
    }

    async wait() {
        if (this.count > 0) {
            this.count--;
            return Promise.resolve();
        } else {
            return new Promise(resolve => {
                this.queue.push(resolve);
            });
        }
    }

    signal() {
        if (this.queue.length > 0) {
            const resolve = this.queue.shift();
            resolve();
        } else {
            this.count++;
        }
    }

    reset(initialCount) {
        this.count = initialCount;
        this.queue = [];
    }
}

class Mutex {
    constructor() {
        this.locked = false;
        this.queue = [];
    }

    async lock() {
        if (!this.locked) {
            this.locked = true;
            return Promise.resolve();
        } else {
            return new Promise(resolve => {
                this.queue.push(resolve);
            });
        }
    }

    unlock() {
        if (this.queue.length > 0) {
            const resolve = this.queue.shift();
            resolve();
        } else {
            this.locked = false;
        }
    }

    reset() {
        this.locked = false;
        this.queue = [];
    }
}

// --- Simulation Components ---

class Buffer {
    constructor(size) {
        this.size = size;
        this.slots = new Array(size).fill(null);
        this.inIdx = 0;
        this.outIdx = 0;
    }

    reset(newSize) {
        this.size = newSize;
        this.slots = new Array(newSize).fill(null);
        this.inIdx = 0;
        this.outIdx = 0;
    }
}

class Simulation {
    constructor() {
        this.isRunning = false;
        this.isPaused = false;
        this.producers = [];
        this.consumers = [];

        // Config defaults
        this.config = {
            bufferSize: 5,
            producerCount: 2,
            consumerCount: 2,
            prodSpeed: 1000,
            consSpeed: 1500,
            criticalSpeed: 800 // Time spent INSIDE the buffer (critical section)
        };

        // State
        this.buffer = new Buffer(this.config.bufferSize);
        this.mutex = new Mutex();
        this.emptySlots = new Semaphore(this.config.bufferSize);
        this.fullSlots = new Semaphore(0);
        // Track indices currently in critical section for visual animations
        this.producingSlots = new Set();
        this.consumingSlots = new Set();

        // UI Callbacks
        this.onLog = (msg, type) => console.log(`[${type}] ${msg}`);
        this.onBufferUpdate = () => { };
        this.onStatsUpdate = () => { };
    }

    init(config) {
        this.config = { ...this.config, ...config };
        this.reset();
    }

    reset() {
        this.isRunning = false;
        this.isPaused = false;

        // Stop existing loops
        this.producers.forEach(p => p.stop());
        this.consumers.forEach(c => c.stop());
        this.producers = [];
        this.consumers = [];

        // Reset primitives
        this.buffer.reset(this.config.bufferSize);
        this.mutex.reset();
        this.emptySlots.reset(this.config.bufferSize);
        this.fullSlots.reset(0);
        this.producingSlots.clear();
        this.consumingSlots.clear();

        this.updateUI();
        this.onLog("Simulation reset.", "system");
    }

    start() {
        if (this.isRunning && !this.isPaused) return;

        if (this.isPaused) {
            this.isPaused = false;
            this.onLog("Simulation resumed.", "system");
            return;
        }

        this.isRunning = true;
        this.onLog("Simulation started.", "system");

        // Spawn Producers
        for (let i = 1; i <= this.config.producerCount; i++) {
            const p = new Producer(i, this);
            this.producers.push(p);
            p.start();
        }

        // Spawn Consumers
        for (let i = 1; i <= this.config.consumerCount; i++) {
            const c = new Consumer(i, this);
            this.consumers.push(c);
            c.start();
        }
    }

    pause() {
        if (this.isRunning) {
            this.isPaused = true;
            this.onLog("Simulation paused.", "system");
        }
    }

    updateUI() {
        // Pass producing/consuming indices so UI can animate slots.
        this.onBufferUpdate(this.buffer, {
            producing: Array.from(this.producingSlots),
            consuming: Array.from(this.consumingSlots)
        });

        // Compute actual buffer occupancy for accurate UI stats.
        const filled = this.buffer.slots.reduce((acc, s) => acc + (s ? 1 : 0), 0);
        const empty = this.buffer.size - filled;

        this.onStatsUpdate({
            empty: empty,
            full: filled,
            inIdx: this.buffer.inIdx,
            outIdx: this.buffer.outIdx
        });
    }
}

class Agent {
    constructor(id, simulation) {
        this.id = id;
        this.sim = simulation;
        this.active = false;
        this.state = 'idle'; // idle, waiting, critical, sleeping
    }

    stop() {
        this.active = false;
    }

    async sleep(ms) {
        return new Promise(resolve => setTimeout(resolve, ms));
    }

    // Helper to handle pause state
    async checkPause() {
        while (this.sim.isPaused && this.active) {
            await this.sleep(100);
        }
    }
}

class Producer extends Agent {
    async start() {
        this.active = true;
        let itemCounter = 1;

        while (this.active) {
            await this.checkPause();
            if (!this.active) break;

            // Produce item (simulate work outside critical section)
            this.state = 'producing';
            this.sim.onLog(`Producer ${this.id} producing item...`, "producer");
            await this.sleep(this.sim.config.prodSpeed);

            await this.checkPause();
            if (!this.active) break;

            // Wait for empty slot
            this.state = 'waiting';
            this.sim.onLog(`Producer ${this.id} waiting for empty slot...`, "producer");
            await this.sim.emptySlots.wait();

            await this.checkPause();
            if (!this.active) break;

            // Acquire Mutex
            this.state = 'waiting_mutex';
            await this.sim.mutex.lock();

            // CRITICAL SECTION START
            this.state = 'critical';
            const item = this.id * 100 + itemCounter;
            const idx = this.sim.buffer.inIdx;

            // Mark this index as being produced for animation and log
            this.sim.producingSlots.add(idx);
            this.sim.onLog(`Producer ${this.id} WRITING ${item} at index ${idx}`, "producer");
            this.sim.updateUI();

            // Simulate time taken to write (Critical Section Delay)
            await this.sleep(this.sim.config.criticalSpeed);

            this.sim.buffer.slots[idx] = { id: item, producer: this.id };
            this.sim.buffer.inIdx = (this.sim.buffer.inIdx + 1) % this.sim.buffer.size;
            itemCounter++;

            // Unmark producing index and update UI
            this.sim.producingSlots.delete(idx);
            this.sim.updateUI();
            // CRITICAL SECTION END

            this.sim.mutex.unlock();
            this.sim.fullSlots.signal();
        }
    }
}

class Consumer extends Agent {
    async start() {
        this.active = true;

        while (this.active) {
            await this.checkPause();
            if (!this.active) break;

            // Wait for full slot
            this.state = 'waiting';
            this.sim.onLog(`Consumer ${this.id} waiting for item...`, "consumer");
            await this.sim.fullSlots.wait();

            await this.checkPause();
            if (!this.active) break;

            // Acquire Mutex
            this.state = 'waiting_mutex';
            await this.sim.mutex.lock();

            // CRITICAL SECTION START
            this.state = 'critical';
            const idx = this.sim.buffer.outIdx;
            const slot = this.sim.buffer.slots[idx];

            if (slot) {
                // Log entering critical section
                // Mark this index as being consumed for animation
                this.sim.consumingSlots.add(idx);
                this.sim.onLog(`Consumer ${this.id} READING ${slot.id} from index ${idx}`, "consumer");
                this.sim.updateUI();

                // Simulate time taken to read (Critical Section Delay)
                await this.sleep(this.sim.config.criticalSpeed);

                this.sim.buffer.slots[idx] = null;
                this.sim.buffer.outIdx = (this.sim.buffer.outIdx + 1) % this.sim.buffer.size;

                // Unmark consuming index and update UI
                this.sim.consumingSlots.delete(idx);
                this.sim.updateUI();
            }
            // CRITICAL SECTION END

            this.sim.mutex.unlock();
            this.sim.emptySlots.signal();

            await this.checkPause();
            if (!this.active) break;

            // Consume item (simulate work outside critical section)
            this.state = 'consuming';
            this.sim.onLog(`Consumer ${this.id} consuming item...`, "consumer");
            await this.sleep(this.sim.config.consSpeed);
        }
    }
}

// --- UI Controller ---

const sim = new Simulation();

// DOM Elements
const els = {
    bufferTrack: document.getElementById('buffer-track'),
    logContent: document.getElementById('log-content'),
    inputs: {
        bufferSize: document.getElementById('buffer-size'),
        prodCount: document.getElementById('prod-count'),
        consCount: document.getElementById('cons-count'),
        prodSpeed: document.getElementById('prod-speed'),
        consSpeed: document.getElementById('cons-speed')
    },
    stats: {
        empty: document.getElementById('stat-empty'),
        full: document.getElementById('stat-full'),
        inIdx: document.getElementById('stat-in'),
        outIdx: document.getElementById('stat-out')
    },
    btns: {
        start: document.getElementById('btn-start'),
        pause: document.getElementById('btn-pause'),
        reset: document.getElementById('btn-reset')
    }
};

// UI Rendering
function renderBuffer(buffer) {
    // Accept optional state for producing/consuming animations
    const state = arguments[1] || { producing: [], consuming: [] };
    const producingSet = new Set(state.producing || []);
    const consumingSet = new Set(state.consuming || []);

    els.bufferTrack.innerHTML = '';

    buffer.slots.forEach((slot, i) => {
        const slotEl = document.createElement('div');
        const classes = ['slot'];

        if (slot) classes.push('filled');
        if (producingSet.has(i)) classes.push('producing');
        if (consumingSet.has(i)) classes.push('consuming');

        slotEl.className = classes.join(' ');
        slotEl.textContent = slot ? slot.id : '_';

        // Add pointers
        if (i === buffer.inIdx) {
            const ptr = document.createElement('div');
            ptr.className = 'pointer in-pointer';
            ptr.textContent = 'IN';
            slotEl.appendChild(ptr);
        }

        if (i === buffer.outIdx) {
            const ptr = document.createElement('div');
            ptr.className = 'pointer out-pointer';
            ptr.textContent = 'OUT';
            slotEl.appendChild(ptr);
        }

        els.bufferTrack.appendChild(slotEl);
    });
}

function appendLog(msg, type) {
    const entry = document.createElement('div');
    entry.className = `log-entry ${type}`;
    const time = new Date().toLocaleTimeString().split(' ')[0];
    entry.textContent = `[${time}] ${msg}`;
    els.logContent.appendChild(entry);
    els.logContent.scrollTop = els.logContent.scrollHeight;
}

// Bind Simulation to UI
sim.onLog = appendLog;
sim.onBufferUpdate = renderBuffer;
sim.onStatsUpdate = (stats) => {
    els.stats.empty.textContent = stats.empty;
    els.stats.full.textContent = stats.full;
    els.stats.inIdx.textContent = stats.inIdx;
    els.stats.outIdx.textContent = stats.outIdx;
};

// Event Listeners
els.btns.start.addEventListener('click', () => {
    const config = {
        bufferSize: parseInt(els.inputs.bufferSize.value),
        producerCount: parseInt(els.inputs.prodCount.value),
        consumerCount: parseInt(els.inputs.consCount.value),
        prodSpeed: parseInt(els.inputs.prodSpeed.value),
        consSpeed: parseInt(els.inputs.consSpeed.value)
    };

    if (!sim.isRunning) {
        sim.init(config);
    }
    sim.start();

    els.btns.start.disabled = true;
    els.btns.pause.disabled = false;
    els.btns.pause.textContent = 'Pause';
    disableInputs(true);
});

els.btns.pause.addEventListener('click', () => {
    if (sim.isPaused) {
        sim.start(); // Resume
        els.btns.pause.textContent = 'Pause';
    } else {
        sim.pause();
        els.btns.pause.textContent = 'Resume';
    }
});

els.btns.reset.addEventListener('click', () => {
    sim.reset();
    els.btns.start.disabled = false;
    els.btns.pause.disabled = true;
    els.btns.pause.textContent = 'Pause';
    disableInputs(false);
});

function disableInputs(disabled) {
    Object.values(els.inputs).forEach(input => input.disabled = disabled);
}

// Initial Render
sim.updateUI();

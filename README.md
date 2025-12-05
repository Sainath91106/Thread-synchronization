# 🧵 Producer–Consumer Visualization (Semaphore + Mutex Simulation)

This project is an interactive **visual simulation of the classic Producer–Consumer problem** using:

- **Counting Semaphores**
- **Binary Semaphore (Mutex)**
- **Circular Buffer**
- **Asynchronous Producer & Consumer “threads”**
- **HTML + CSS + JavaScript UI**

It demonstrates how synchronization works in operating systems, but in a **fully animated and user-friendly** web interface.

---

## 🚀 Live Features

### ✔️ Adjustable Parameters
- Buffer size  
- Number of producers  
- Number of consumers  
- Production speed  
- Consumption speed  
- Critical section delay

### ✔️ Real-Time Visualization
- Circular buffer updated live  
- Animated IN and OUT pointers  
- Highlighted slots when being produced/consumed  
- Log panel showing system activity  
- Semaphore stats (empty slots, full slots)  
- Color-coded producer and consumer operations  

### ✔️ Interactive Controls
- **Start Simulation**
- **Pause / Resume**
- **Reset**
- UI automatically disables inputs when running

---

## 🧩 How It Works

This project implements OS-level concurrency concepts **in JavaScript**, using `async/await` to mimic thread behavior.

### 🔹 Semaphores
Implemented with counters and a waiting queue:
```js
sem.wait()  → decreases count or blocks
sem.signal() → increases count or wakes a blocked thread

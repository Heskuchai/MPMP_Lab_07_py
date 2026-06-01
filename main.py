import asyncio
import random
import logging
import statistics
from collections import deque

logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s [%(levelname)s] %(message)s', 
    datefmt='%H:%M:%S'
)

class PipePressureMonitor:
    def __init__(self, jump_threshold=1.5, window_size=5):
        self.queue = asyncio.Queue(maxsize=10)
        self.critical_event = asyncio.Event()
        self.jump_threshold = jump_threshold
        self.window_size = window_size
        self.history = deque(maxlen=window_size)
        self.last_pressure = None

    async def sensor_producer(self):
        """Продюсер: імітація датчика тиску в трубах."""
        try:
            while not self.critical_event.is_set():
                if random.random() < 0.05:
                    pressure = round(random.uniform(4.0, 5.0), 2) 
                else:
                    pressure = round(random.uniform(2.0, 2.5), 2)
                
                try:
                    await asyncio.wait_for(self.queue.put(pressure), timeout=1.0)
                    logging.info(f"[Sensor] Зчитано тиск: {pressure} атм")
                except asyncio.TimeoutError:
                    logging.warning("[Sensor] Черга переповнена, очікування...")
                
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            logging.info("[Sensor] Роботу датчика припинено.")

    async def pressure_consumer(self):
        """Споживач: пошук медіанного значення та перевірка стрибка тиску."""
        try:
            while not self.critical_event.is_set():
                pressure = await self.queue.get()
                self.history.append(pressure)
                
                if len(self.history) == self.window_size:
                    median_pressure = statistics.median(self.history)
                    logging.info(f"[Consumer] Медіанний тиск (за останні {self.window_size}): {median_pressure:.2f} атм")
                
                if self.last_pressure is not None:
                    jump = abs(pressure - self.last_pressure)
                    if jump > self.jump_threshold:
                        logging.error(f"[Consumer] УВАГА! Різкий стрибок тиску: {jump:.2f} атм (поріг > {self.jump_threshold})!")
                        self.critical_event.set()
                
                self.last_pressure = pressure
                self.queue.task_done()
                
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            logging.info("[Consumer] Аналітичний модуль зупинено.")

    async def emergency_watchdog(self):
        """Монітор: очікує на подію для аварійного реагування."""
        await self.critical_event.wait()
        logging.critical("[Watchdog] АВАРІЯ! Перекрито аварійні клапани. Ініціалізовано зупинку системи.")

async def main():
    monitor = PipePressureMonitor(jump_threshold=1.5, window_size=5)
    logging.info("Старт системи моніторингу тиску в трубах")

    tasks = [
        asyncio.create_task(monitor.sensor_producer()),
        asyncio.create_task(monitor.pressure_consumer()),
        asyncio.create_task(monitor.emergency_watchdog())
    ]

    event_wait_task = asyncio.create_task(monitor.critical_event.wait())
    
    await asyncio.wait([event_wait_task], return_when=asyncio.FIRST_COMPLETED)

    logging.info("Main: Скасування всіх активних завдань")
    for t in tasks:
        t.cancel()
    
    await asyncio.gather(*tasks, return_exceptions=True)
    logging.info("Системи вимкнено")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Програму зупинено користувачем")
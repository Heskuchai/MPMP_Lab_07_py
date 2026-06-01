import asyncio
import random
import logging
import statistics
from collections import deque
from datetime import datetime

logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s [%(levelname)s] %(message)s', 
    datefmt='%H:%M:%S'
)

class AdvancedPipePressureMonitor:
    def __init__(self, jump_threshold=1.5, window_size=5):
        self.queue = asyncio.Queue(maxsize=15)
        self.critical_event = asyncio.Event()
        
        self.jump_threshold = jump_threshold
        self.window_size = window_size
        self.history = deque(maxlen=window_size)
        self.last_pressure = None
        
        self.processed_count = 0

    async def sensor_producer(self):
        """Продюсер: генерує дані та іноді 'ламається', щоб викликати Timeout."""
        try:
            while not self.critical_event.is_set():
                if random.random() < 0.05:
                    logging.warning("[Sensor] Імітація обриву зв'язку з датчиком (затримка 4 сек)")
                    await asyncio.sleep(4.0)
                
                if random.random() < 0.05:
                    pressure = round(random.uniform(4.0, 5.0), 2) 
                else:
                    pressure = round(random.uniform(2.0, 2.5), 2)
                
                try:
                    await asyncio.wait_for(self.queue.put(pressure), timeout=1.0)
                except asyncio.TimeoutError:
                    logging.warning("[Sensor] Черга переповнена")
                
                await asyncio.sleep(0.4)
        except asyncio.CancelledError:
            logging.info("[Sensor] Роботу датчика припинено")

    async def consumer_analyzer(self):
        """Споживач 1: Аналізує дані на критичні стрибки та шукає медіану"""
        try:
            while not self.critical_event.is_set():
                try:
                    pressure = await asyncio.wait_for(self.queue.get(), timeout=3.0)
                    self.processed_count += 1
                    
                    self.history.append(pressure)
                    if len(self.history) == self.window_size:
                        median_pressure = statistics.median(self.history)
                        logging.info(f"[Analyzer] Медіанний тиск: {median_pressure:.2f} атм")
                    
                    if self.last_pressure is not None:
                        jump = abs(pressure - self.last_pressure)
                        if jump > self.jump_threshold:
                            logging.error(f"[Analyzer] СТРИБОК ТИСКУ: {jump:.2f} атм!")
                            self.critical_event.set()
                    
                    self.last_pressure = pressure
                    self.queue.task_done()
                    await asyncio.sleep(0.1)
                except asyncio.TimeoutError:
                    logging.error("[Timeout] Аналізатор: Дані не надходять більше 3 секунд! Аварія!")
                    self.critical_event.set()
        except asyncio.CancelledError:
            logging.info("[Analyzer] Модуль аналітики зупинено")

    async def consumer_logger(self):
        """Споживач 2: Логує отримані з тієї ж черги дані у текстовий файл"""
        try:
            with open("sensor_log.txt", "a", encoding="utf-8") as f:
                f.write(f"\nЗапуск логування: {datetime.now().strftime('%H:%M:%S')}\n")
                while not self.critical_event.is_set():
                    try:
                        pressure = await asyncio.wait_for(self.queue.get(), timeout=3.0)
                        self.processed_count += 1
                        
                        f.write(f"[{datetime.now().strftime('%H:%M:%S')}] Зафіксовано тиск: {pressure} атм\n")
                        f.flush()
                        
                        self.queue.task_done()
                        await asyncio.sleep(0.1)
                    except asyncio.TimeoutError:
                        logging.error("[Timeout] Логер: Дані відсутні!")
                        self.critical_event.set()
        except asyncio.CancelledError:
            logging.info("[Logger] Файловий логер зупинено")

    async def performance_metrics(self):
        """Метрики: Виводить статистику щосекунди."""
        try:
            while not self.critical_event.is_set():
                await asyncio.sleep(1.0)
                logging.info(f"[Metrics] Розмір черги: {self.queue.qsize()} | Оброблено повідомлень: {self.processed_count}")
        except asyncio.CancelledError:
            logging.info("[Metrics] Моніторинг продуктивності вимкнено.")

    async def emergency_watchdog(self):
        """Монітор: очікує на подію."""
        await self.critical_event.wait()
        logging.critical("[Watchdog] КРИТИЧНА СИТУАЦІЯ. Система ініціює зупинку")

async def main():
    monitor = AdvancedPipePressureMonitor()
    logging.info("Старт розширеної системи моніторингу")

    tasks = [
        asyncio.create_task(monitor.sensor_producer()),
        asyncio.create_task(monitor.consumer_analyzer()),
        asyncio.create_task(monitor.consumer_logger()),
        asyncio.create_task(monitor.performance_metrics()),
        asyncio.create_task(monitor.emergency_watchdog())
    ]

    event_wait_task = asyncio.create_task(monitor.critical_event.wait())
    await asyncio.wait([event_wait_task], return_when=asyncio.FIRST_COMPLETED)

    logging.info("Main: Розпочато скасування завдань")
    for t in tasks:
        t.cancel()
    
    await asyncio.gather(*tasks, return_exceptions=True)
    logging.info("Систему безпечно вимкнено")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Зупинено користувачем")
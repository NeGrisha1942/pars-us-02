# STREAMING_PBF_PARSER.py
import osmium
import pandas as pd
import json
import time
import os
import math

class StreamingChurchHandler(osmium.SimpleHandler):
    def __init__(self, output_file, batch_size=10000):
        super(StreamingChurchHandler, self).__init__()
        self.output_file = output_file
        self.batch_size = batch_size
        self.current_batch = []
        self.total_count = 0
        self.batch_count = 0
        self.start_time = time.time()
        self.last_update_time = time.time()
        
      
        self.nodes_processed = 0
        self.ways_processed = 0
        self.total_objects_estimated = 700000000  
        
        
        with open(output_file, 'w', encoding='utf-8') as f:
            f.write('name,latitude,longitude,denomination,city,state,address,type\n')
        
        print(" ЗАПУСК ПОТОКОВОГО ПАРСИНГА PBF")
        print(f" Результат: {output_file}")
        print(f" Размер батча: {batch_size} записей")
        print("=" * 60)
    
    def node(self, n):
        self.nodes_processed += 1
        if n.tags.get('amenity') == 'place_of_worship':
            church = self.extract_church_data(n, 'node')
            if church:
                self.current_batch.append(church)
                self.total_count += 1
                
             
                if len(self.current_batch) >= self.batch_size:
                    self.save_batch()
        
      
        if self.nodes_processed % 100000 == 0:
            self.print_progress()
    
    def way(self, w):
        self.ways_processed += 1
        if w.tags.get('amenity') == 'place_of_worship':
            church = self.extract_church_data(w, 'way')
            if church:
                self.current_batch.append(church)
                self.total_count += 1
                
              
                if len(self.current_batch) >= self.batch_size:
                    self.save_batch()
    
    def extract_church_data(self, obj, obj_type):
       
        name = obj.tags.get('name', '').strip()
        if not name:
            return None
            
        church = {
            'name': name,
            'latitude': '',
            'longitude': '',
            'denomination': obj.tags.get('denomination', ''),
            'city': obj.tags.get('addr:city', ''),
            'state': obj.tags.get('addr:state', ''),
            'address': obj.tags.get('addr:street', ''),
            'type': obj_type
        }
        
        
        if obj_type == 'node' and hasattr(obj, 'location'):
            church['latitude'] = obj.location.lat
            church['longitude'] = obj.location.lon
        
        return church
    
    def print_progress(self):
        
        current_time = time.time()
        elapsed = current_time - self.start_time
        total_objects = self.nodes_processed + self.ways_processed
        
       
        progress_percent = (total_objects / self.total_objects_estimated) * 100
        
       
        objects_per_second = total_objects / elapsed if elapsed > 0 else 0
        
        
        if objects_per_second > 0:
            remaining_objects = self.total_objects_estimated - total_objects
            remaining_time = remaining_objects / objects_per_second
            remaining_time_str = self.format_time(remaining_time)
        else:
            remaining_time_str = "расчет..."
        
        print(f"\n ПРОГРЕСС ПАРСИНГА:")
        print(f"   Обработано объектов: {total_objects:,} / ~{self.total_objects_estimated:,}")
        print(f"   Прогресс: {progress_percent:.1f}%")
        print(f"   Найдено церквей: {self.total_count:,}")
        print(f"   Скорость: {objects_per_second:,.0f} obj/сек")
        print(f"   Прошло времени: {self.format_time(elapsed)}")
        print(f"   Осталось времени: {remaining_time_str}")
        print(f"   Nodes: {self.nodes_processed:,}")
        print(f"   Ways: {self.ways_processed:,}")
        print("-" * 50)
    
    def format_time(self, seconds):
     
        if seconds < 60:
            return f"{seconds:.0f} сек"
        elif seconds < 3600:
            minutes = seconds / 60
            return f"{minutes:.1f} мин"
        else:
            hours = seconds / 3600
            return f"{hours:.1f} час"
    
    def save_batch(self):
       
        if not self.current_batch:
            return
        
        batch_start_time = time.time()
        
        with open(self.output_file, 'a', encoding='utf-8') as f:
            for church in self.current_batch:
                line = (
                    f'"{church["name"].replace('"', '""')}",'
                    f'{church["latitude"]},'
                    f'{church["longitude"]},'
                    f'"{church["denomination"].replace('"', '""')}",'
                    f'"{church["city"].replace('"', '""')}",'
                    f'"{church["state"].replace('"', '""')}",'
                    f'"{church["address"].replace('"', '""')}",'
                    f'{church["type"]}\n'
                )
                f.write(line)
        
        batch_time = time.time() - batch_start_time
        self.batch_count += 1
        
        elapsed = time.time() - self.start_time
        churches_per_second = len(self.current_batch) / batch_time if batch_time > 0 else 0
        
        print(f" Батч {self.batch_count} сохранен:")
        print(f"   Церквей в батче: {len(self.current_batch):,}")
        print(f"   Время сохранения: {batch_time:.2f} сек")
        print(f"   Скорость записи: {churches_per_second:.0f} церквей/сек")
        print(f"   Всего сохранено: {self.total_count:,} церквей")
        
        self.current_batch = []
    
    def close(self):
       
        if self.current_batch:
            print(" Сохраняем последний батч...")
            self.save_batch()
        
        total_time = time.time() - self.start_time
        total_objects = self.nodes_processed + self.ways_processed
        
        print("\n" + "=" * 60)
        print(" ПАРСИНГ ЗАВЕРШЕН!")
        print("=" * 60)
        
        print(f" ИТОГОВАЯ СТАТИСТИКА:")
        print(f"   Всего времени: {self.format_time(total_time)}")
        print(f"   Обработано объектов: {total_objects:,}")
        print(f"   Найдено церквей: {self.total_count:,}")
        print(f"   Сохранено батчей: {self.batch_count}")
        print(f"   Nodes обработано: {self.nodes_processed:,}")
        print(f"   Ways обработано: {self.ways_processed:,}")
        
        if total_time > 0:
            print(f"   Средняя скорость: {total_objects/total_time:,.0f} obj/сек")
            print(f"   Эффективность: {self.total_count/total_objects*100:.3f}% (церкви/объекты)")
        
        print(f" Файл результатов: {self.output_file}")
        print("=" * 60)

def estimate_file_objects(pbf_file):
    
    print(" Анализируем размер файла...")
    file_size_gb = os.path.getsize(pbf_file) / (1024 ** 3)
    
   
    estimated_objects = int(file_size_gb * 70000000)
    
    print(f" Размер файла: {file_size_gb:.1f} GB")
    print(f" Примерное количество объектов: {estimated_objects:,}")
    print(f" Ожидаемое время: {estimated_objects/400000/60:.1f} минут")
    
    return estimated_objects

def stream_parse_pbf():
    
    pbf_file = "us-latest.osm.pbf"
    csv_file = "streaming_churches.csv"
    
    if not os.path.exists(pbf_file):
        print(f" Файл {pbf_file} не найден!")
        print("Скачай его: https://download.geofabrik.de/north-america/us-latest.osm.pbf")
        return
    
   
    estimated_objects = estimate_file_objects(pbf_file)
    
   
    batch_size = 10000 if estimated_objects > 500000000 else 5000
    
    handler = StreamingChurchHandler(csv_file, batch_size=batch_size)
    handler.total_objects_estimated = estimated_objects
    
    try:
        print("\n НАЧИНАЕМ ПАРСИНГ...")
        handler.apply_file(pbf_file, locations=True)
        handler.close()
        
    except Exception as e:
        print(f" Ошибка во время парсинга: {e}")
        handler.close()
        
    except KeyboardInterrupt:
        print(f"\n  ПАРСИНГ ПРЕРВАН ПОЛЬЗОВАТЕЛЕМ")
        handler.close()

if __name__ == "__main__":
    stream_parse_pbf()
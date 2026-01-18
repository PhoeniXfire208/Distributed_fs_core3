# backend_flask_swagger.py
import os
import uuid
import json
import threading
import time
from datetime import datetime
from pathlib import Path
from flask import Flask, request, jsonify, send_file, Response
from werkzeug.utils import secure_filename
from flasgger import Swagger, swag_from
import requests

# === Настройки ===
BASE_DIR = Path("storage")
MIN_CHUNKS = 3  # Минимальное количество чанков
CHUNK_SIZE = 1 * 1024 * 1024  # 1 MB
WORKER_PORTS = [8001, 8002, 8003, 8004]
METADATA_FILE = BASE_DIR / "metadata.json"
os.makedirs(BASE_DIR, exist_ok=True)

# === Flask Приложение (Оркестратор) ===
app = Flask(__name__)
app.config['MAX_CONTENT_LENGTH'] = 100 * 1024 * 1024  # 100MB max

# === Настройка Swagger ===
app.config['SWAGGER'] = {
    'title': 'Distributed File Storage API',
    'uiversion': 3,
    'description': 'Распределенное файловое хранилище с балансировкой нагрузки',
    'version': '1.0.0',
    'termsOfService': '',
    'contact': {
        'name': 'DFS Team',
        'url': 'http://example.com',
    },
    'license': {
        'name': 'MIT',
        'url': 'https://opensource.org/licenses/MIT',
    },
    'tags': [
        {
            'name': 'files',
            'description': 'Операции с файлами'
        },
        {
            'name': 'workers', 
            'description': 'Управление воркерами'
        },
        {
            'name': 'system',
            'description': 'Системные endpoints'
        }
    ]
}

swagger = Swagger(app)

# === CORS Middleware ===
@app.after_request
def after_request(response):
    response.headers.add('Access-Control-Allow-Origin', '*')
    response.headers.add('Access-Control-Allow-Headers', 'Content-Type,Authorization,chunk-id')
    response.headers.add('Access-Control-Allow-Methods', 'GET,PUT,POST,DELETE,OPTIONS')
    return response

# === Вспомогательные функции ===
def save_metadata(metadata):
    """Сохраняет метаданные в файл"""
    try:
        with open(METADATA_FILE, 'w', encoding='utf-8') as f:
            json.dump(metadata, f, indent=2, ensure_ascii=False)
        return True
    except Exception as e:
        print(f"⚠️ Ошибка сохранения метаданных: {e}")
        return False

def load_metadata():
    """Загружает метаданные из файла"""
    if not METADATA_FILE.exists():
        return {}
    try:
        with open(METADATA_FILE, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception as e:
        print(f"❌ Ошибка загрузки метаданных: {e}")
        return {}

# === Воркер ===
def run_worker(worker_id: int, port: int):
    """Запускает Flask приложение воркера"""
    from flask import Flask as WorkerFlask
    
    worker_app = WorkerFlask(f"worker_{worker_id}")
    
    WORKER_DIR = BASE_DIR / f"worker-{worker_id}"
    os.makedirs(WORKER_DIR, exist_ok=True)
    
    @worker_app.route('/upload_chunk', methods=['POST'])
    def upload_chunk():
        """Принимает чанк файла от оркестратора"""
        try:
            chunk_id = request.headers.get('chunk-id', '')
            if not chunk_id:
                return jsonify({"error": "Missing chunk-id header"}), 400
            
            content = request.data
            if not content:
                return jsonify({"error": "Empty chunk"}), 400
            
            # Сохраняем чанк на диск
            chunk_path = WORKER_DIR / chunk_id
            with open(chunk_path, 'wb') as f:
                f.write(content)
            
            print(f"📦 [Worker {worker_id}] Chunk saved: {chunk_id} ({len(content)} bytes)")
            return jsonify({
                "status": "saved", 
                "chunk_id": chunk_id, 
                "worker_id": worker_id
            })
            
        except Exception as e:
            print(f"❌ [Worker {worker_id}] Upload error: {e}")
            return jsonify({"error": str(e)}), 500
    
    @worker_app.route('/chunk/<chunk_id>', methods=['GET'])
    def get_chunk(chunk_id):
        """Возвращает чанк по запросу"""
        chunk_path = WORKER_DIR / chunk_id
        if not chunk_path.exists():
            return jsonify({"error": "Chunk not found"}), 404
        
        return send_file(
            chunk_path,
            mimetype='application/octet-stream',
            as_attachment=False
        )
    
    @worker_app.route('/health', methods=['GET'])
    def health():
        """Проверка здоровья воркера"""
        return jsonify({"status": "ok", "worker_id": worker_id})
    
    # Запускаем воркер
    worker_app.run(host='127.0.0.1', port=port, debug=False, use_reloader=False)

# === Оркестратор API ===
@app.route('/upload', methods=['POST'])
@swag_from({
    'tags': ['files'],
    'summary': 'Загрузить файл',
    'description': 'Загружает файл и распределяет его чанки по воркерам',
    'consumes': ['multipart/form-data'],
    'produces': ['application/json'],
    'parameters': [
        {
            'name': 'file',
            'in': 'formData',
            'type': 'file',
            'required': True,
            'description': 'Файл для загрузки в распределенное хранилище'
        }
    ],
    'responses': {
        200: {
            'description': 'Файл успешно загружен',
            'schema': {
                'type': 'object',
                'properties': {
                    'file_id': {
                        'type': 'string',
                        'example': '550e8400-e29b-41d4-a716-446655440000',
                        'description': 'Уникальный идентификатор файла'
                    },
                    'message': {
                        'type': 'string',
                        'example': 'Файл "example.txt" успешно загружен'
                    },
                    'total_chunks': {
                        'type': 'integer',
                        'example': 3,
                        'description': 'Количество созданных чанков'
                    },
                    'size_mb': {
                        'type': 'number',
                        'format': 'float',
                        'example': 2.5,
                        'description': 'Размер файла в мегабайтах'
                    },
                    'distribution': {
                        'type': 'object',
                        'example': {'worker-1': 1, 'worker-2': 1, 'worker-3': 1},
                        'description': 'Распределение чанков по воркерам'
                    },
                    'workers_used': {
                        'type': 'string',
                        'example': '3 из 3',
                        'description': 'Количество использованных воркеров'
                    }
                }
            }
        },
        400: {
            'description': 'Ошибка в запросе',
            'schema': {
                'type': 'object',
                'properties': {
                    'error': {
                        'type': 'string',
                        'example': 'Файл пуст'
                    }
                }
            }
        },
        500: {
            'description': 'Внутренняя ошибка сервера',
            'schema': {
                'type': 'object',
                'properties': {
                    'error': {
                        'type': 'string',
                        'example': 'Не удалось загрузить ни одного чанка'
                    }
                }
            }
        }
    }
})
def upload_file():
    """Загружает файл и распределяет его по воркерам"""
    if 'file' not in request.files:
        return jsonify({"error": "No file provided"}), 400
    
    file = request.files['file']
    if file.filename == '':
        return jsonify({"error": "No file selected"}), 400
    
    file_id = str(uuid.uuid4())
    chunks = []
    
    print(f"📤 Начинаем загрузку файла: {file.filename}")
    
    # Читаем весь файл
    content = file.read()
    file_size = len(content)
    
    if file_size == 0:
        return jsonify({"error": "Файл пуст"}), 400
    
    total_size_mb = round(file_size / (1024 * 1024), 2)
    print(f"📊 Размер файла: {total_size_mb} MB ({file_size} bytes)")
    
    # Рассчитываем оптимальный размер чанков
    if file_size < MIN_CHUNKS * CHUNK_SIZE:
        chunk_count = min(MIN_CHUNKS, file_size)
        chunk_size = max(1, file_size // chunk_count)
    else:
        chunk_size = CHUNK_SIZE
        chunk_count = (file_size + chunk_size - 1) // chunk_size
    
    # Гарантируем минимум 3 чанка
    if chunk_count < MIN_CHUNKS:
        chunk_count = MIN_CHUNKS
        chunk_size = max(1, file_size // MIN_CHUNKS)
    
    print(f"🔪 Будет создано {chunk_count} чанков по ~{chunk_size} байт")
    
    # Распределяем чанки по воркерам
    chunk_index = 0
    uploaded_chunks = 0
    
    for i in range(0, file_size, chunk_size):
        chunk_data = content[i:i + chunk_size]
        if len(chunk_data) == 0:
            continue
        
        # Генерируем уникальный ID для чанка
        safe_filename = secure_filename(file.filename)
        chunk_id = f"{safe_filename}.part{chunk_index}.{file_id}.bin"
        
        # Распределяем по воркерам round-robin
        worker_index = chunk_index % len(WORKER_PORTS)
        worker_port = WORKER_PORTS[worker_index]
        
        print(f"📦 Чанк {chunk_index} ({len(chunk_data)} bytes) -> worker {worker_port}")
        
        try:
            # Отправляем чанк воркеру
            response = requests.post(
                f"http://127.0.0.1:{worker_port}/upload_chunk",
                headers={
                    "chunk-id": chunk_id,
                    "Content-Type": "application/octet-stream"
                },
                data=chunk_data,
                timeout=30
            )
            
            if response.status_code == 200:
                chunks.append({
                    "chunk_id": chunk_id,
                    "chunk_index": chunk_index,
                    "worker_port": worker_port,
                    "size": len(chunk_data),
                    "worker_id": worker_index + 1
                })
                uploaded_chunks += 1
                print(f"✅ Чанк {chunk_index} успешно сохранён на worker-{worker_index + 1}")
            else:
                print(f"❌ Ошибка загрузки чанка {chunk_index}: {response.status_code}")
                # Пробуем следующий воркер
                fallback_index = (worker_index + 1) % len(WORKER_PORTS)
                fallback_port = WORKER_PORTS[fallback_index]
                
                print(f"🔄 Пробуем fallback worker {fallback_port}...")
                
                response = requests.post(
                    f"http://127.0.0.1:{fallback_port}/upload_chunk",
                    headers={"chunk-id": chunk_id},
                    data=chunk_data,
                    timeout=30
                )
                
                if response.status_code == 200:
                    chunks.append({
                        "chunk_id": chunk_id,
                        "chunk_index": chunk_index,
                        "worker_port": fallback_port,
                        "size": len(chunk_data),
                        "worker_id": fallback_index + 1
                    })
                    uploaded_chunks += 1
                    print(f"✅ Чанк {chunk_index} сохранён на fallback worker-{fallback_index + 1}")
                else:
                    print(f"❌ Fallback также не сработал: {response.status_code}")
                    
        except Exception as e:
            print(f"❌ Критическая ошибка загрузки чанка {chunk_index}: {str(e)}")
            continue
        
        chunk_index += 1
    
    if uploaded_chunks == 0:
        return jsonify({"error": "Не удалось загрузить ни одного чанка"}), 500
    
    # Статистика распределения по воркерам
    distribution = {}
    for chunk in chunks:
        worker_id = chunk.get("worker_id", 1)
        distribution[f"worker-{worker_id}"] = distribution.get(f"worker-{worker_id}", 0) + 1
    
    print(f"📊 Распределение чанков по воркерам: {distribution}")
    
    # Сохраняем метаданные
    metadata = load_metadata()
    
    metadata[file_id] = {
        "file_id": file_id,
        "filename": file.filename,
        "original_size": file_size,
        "size_mb": total_size_mb,
        "chunks": chunks,
        "uploaded_at": datetime.utcnow().isoformat(),
        "distribution": distribution,
        "content_type": file.content_type if hasattr(file, 'content_type') else 'application/octet-stream'
    }
    
    if not save_metadata(metadata):
        print("⚠️ Ошибка сохранения метаданных")
    
    return jsonify({
        "file_id": file_id, 
        "message": f"Файл '{file.filename}' успешно загружен",
        "total_chunks": len(chunks),
        "size_mb": total_size_mb,
        "distribution": distribution,
        "workers_used": f"{len(set([c['worker_port'] for c in chunks]))} из {len(WORKER_PORTS)}"
    })

@app.route('/files', methods=['GET'])
@swag_from({
    'tags': ['files'],
    'summary': 'Список файлов',
    'description': 'Возвращает список всех загруженных файлов с метаданными',
    'produces': ['application/json'],
    'responses': {
        200: {
            'description': 'Список файлов',
            'schema': {
                'type': 'array',
                'items': {
                    'type': 'object',
                    'properties': {
                        'file_id': {
                            'type': 'string',
                            'example': '550e8400-e29b-41d4-a716-446655440000'
                        },
                        'filename': {
                            'type': 'string',
                            'example': 'example.txt'
                        },
                        'size_mb': {
                            'type': 'number',
                            'format': 'float',
                            'example': 2.5
                        },
                        'total_chunks': {
                            'type': 'integer',
                            'example': 3
                        },
                        'chunks_by_worker': {
                            'type': 'object',
                            'example': {'worker-1': 1, 'worker-2': 1, 'worker-3': 1}
                        },
                        'uploaded_at': {
                            'type': 'string',
                            'format': 'date-time',
                            'example': '2025-12-29T10:30:00Z'
                        },
                        'type': {
                            'type': 'string',
                            'example': 'text/plain'
                        }
                    }
                }
            }
        }
    }
})
def list_files():
    """Возвращает список всех загруженных файлов"""
    metadata = load_metadata()
    
    result = []
    for file_id, file_info in metadata.items():
        # Подсчитываем распределение по воркерам
        chunks_by_worker = {}
        for chunk in file_info.get("chunks", []):
            worker_port = chunk.get("worker_port")
            if worker_port:
                worker_key = f"worker-{WORKER_PORTS.index(worker_port) + 1}"
                chunks_by_worker[worker_key] = chunks_by_worker.get(worker_key, 0) + 1
        
        result.append({
            "file_id": file_info.get("file_id", file_id),
            "filename": file_info.get("filename", "Unknown"),
            "size_mb": file_info.get("size_mb", 0),
            "total_chunks": len(file_info.get("chunks", [])),
            "chunks_by_worker": chunks_by_worker,
            "uploaded_at": file_info.get("uploaded_at", ""),
            "type": file_info.get("content_type", "unknown")
        })
    
    # Сортируем по дате загрузки (новые первыми)
    result.sort(key=lambda x: x.get("uploaded_at", ""), reverse=True)
    return jsonify(result)

@app.route('/download/<file_id>', methods=['GET'])
@swag_from({
    'tags': ['files'],
    'summary': 'Скачать файл',
    'description': 'Собирает файл из чанков на воркерах и возвращает целый файл',
    'produces': ['application/octet-stream'],
    'parameters': [
        {
            'name': 'file_id',
            'in': 'path',
            'type': 'string',
            'required': True,
            'description': 'ID файла для скачивания'
        }
    ],
    'responses': {
        200: {
            'description': 'Файл для скачивания',
            'content': {
                'application/octet-stream': {
                    'schema': {
                        'type': 'string',
                        'format': 'binary'
                    }
                }
            }
        },
        404: {
            'description': 'Файл не найден'
        }
    }
})
def download_file(file_id):
    """Скачивает файл, собирая его из чанков"""
    metadata = load_metadata()
    
    if file_id not in metadata:
        return jsonify({"error": "Файл не найден"}), 404
    
    file_info = metadata[file_id]
    filename = file_info.get("filename", "file")
    chunks = file_info.get("chunks", [])
    
    if not chunks:
        return jsonify({"error": "Чанки файла не найдены"}), 404
    
    # Сортируем чанки по индексу
    sorted_chunks = sorted(chunks, key=lambda x: x.get("chunk_index", 0))
    
    print(f"📥 Начинаем сборку файла '{filename}' из {len(sorted_chunks)} чанков")
    
    def generate():
        """Генератор для потоковой отдачи файла"""
        total_received = 0
        
        for i, chunk in enumerate(sorted_chunks):
            worker_port = chunk.get("worker_port")
            chunk_id = chunk.get("chunk_id")
            chunk_size = chunk.get("size", 0)
            
            if not worker_port or not chunk_id:
                print(f"⚠️ Пропускаем чанк {i} - нет данных о воркере или ID")
                continue
            
            print(f"🔗 Загружаем чанк {i+1}/{len(sorted_chunks)} с worker {worker_port} ({chunk_size} bytes)")
            
            try:
                response = requests.get(
                    f"http://127.0.0.1:{worker_port}/chunk/{chunk_id}",
                    stream=True,
                    timeout=30
                )
                
                if response.status_code == 200:
                    for data in response.iter_content(chunk_size=8192):
                        if data:
                            total_received += len(data)
                            yield data
                else:
                    print(f"⚠️ Ошибка загрузки чанка {chunk_id}: {response.status_code}")
            except Exception as e:
                print(f"⚠️ Ошибка при загрузке чанка {chunk_id}: {str(e)}")
                continue
        
        print(f"✅ Файл собран! Всего получено: {total_received} bytes")
    
    # Определяем Content-Type для ответа
    content_type = file_info.get("content_type", "application/octet-stream")
    
    headers = {
        'Content-Disposition': f'attachment; filename="{filename}"',
        'Content-Type': content_type
    }
    
    return Response(
        generate(),
        headers=headers,
        mimetype=content_type
    )

@app.route('/workers/status', methods=['GET'])
@swag_from({
    'tags': ['workers'],
    'summary': 'Статус воркеров',
    'description': 'Возвращает статус всех воркеров в системе',
    'produces': ['application/json'],
    'responses': {
        200: {
            'description': 'Статус воркеров',
            'schema': {
                'type': 'array',
                'items': {
                    'type': 'object',
                    'properties': {
                        'worker': {
                            'type': 'string',
                            'example': 'worker-1'
                        },
                        'port': {
                            'type': 'integer',
                            'example': 8001
                        },
                        'status': {
                            'type': 'string',
                            'example': '🟢 Работает'
                        },
                        'stored_chunks': {
                            'type': 'integer',
                            'example': 15
                        },
                        'total_size_kb': {
                            'type': 'number',
                            'format': 'float',
                            'example': 5120.5
                        },
                        'sample_chunks': {
                            'type': 'array',
                            'items': {'type': 'string'},
                            'example': ['file1.txt.part0.bin (12.5 KB)', 'file2.jpg.part1.bin (45.2 KB)']
                        }
                    }
                }
            }
        }
    }
})
def workers_status():
    """Возвращает статус всех воркеров"""
    statuses = []
    
    for i, port in enumerate(WORKER_PORTS, 1):
        try:
            response = requests.get(f"http://127.0.0.1:{port}/health", timeout=3)
            if response.status_code == 200:
                status = "🟢 Работает"
                worker_dir = BASE_DIR / f"worker-{i}"
                if worker_dir.exists():
                    files = list(worker_dir.glob("*"))
                    files_count = len(files)
                    total_size = sum(f.stat().st_size for f in files)
                    # Примеры файлов
                    sample_files = []
                    for f in files[:5]:  # первые 5 файлов
                        name = f.name
                        if len(name) > 30:
                            name = name[:27] + "..."
                        size_kb = f.stat().st_size / 1024
                        sample_files.append(f"{name} ({size_kb:.1f} KB)")
                else:
                    files_count = 0
                    total_size = 0
                    sample_files = []
            else:
                status = "🔴 Не отвечает"
                files_count = 0
                total_size = 0
                sample_files = []
        except Exception as e:
            status = f"🔴 Ошибка: {str(e)[:30]}"
            files_count = 0
            total_size = 0
            sample_files = []
        
        statuses.append({
            "worker": f"worker-{i}",
            "port": port,
            "status": status,
            "stored_chunks": files_count,
            "total_size_kb": round(total_size / 1024, 2),
            "sample_chunks": sample_files
        })
    
    return jsonify(statuses)

@app.route('/file/<file_id>/info', methods=['GET'])
@swag_from({
    'tags': ['files'],
    'summary': 'Информация о файле',
    'description': 'Возвращает детальную информацию о файле и его чанках',
    'parameters': [
        {
            'name': 'file_id',
            'in': 'path',
            'type': 'string',
            'required': True,
            'description': 'ID файла'
        }
    ],
    'responses': {
        200: {
            'description': 'Детальная информация о файле',
            'schema': {
                'type': 'object',
                'properties': {
                    'file_id': {'type': 'string'},
                    'filename': {'type': 'string'},
                    'original_size': {'type': 'integer'},
                    'size_mb': {'type': 'number', 'format': 'float'},
                    'type': {'type': 'string'},
                    'uploaded_at': {'type': 'string', 'format': 'date-time'},
                    'total_chunks': {'type': 'integer'},
                    'distribution': {'type': 'object'},
                    'chunks_by_worker': {
                        'type': 'object',
                        'additionalProperties': {
                            'type': 'array',
                            'items': {
                                'type': 'object',
                                'properties': {
                                    'index': {'type': 'integer'},
                                    'id': {'type': 'string'},
                                    'size': {'type': 'integer'},
                                    'size_kb': {'type': 'number', 'format': 'float'}
                                }
                            }
                        }
                    },
                    'workers_used': {'type': 'integer'}
                }
            }
        },
        404: {
            'description': 'Файл не найден'
        }
    }
})
def file_info(file_id):
    """Возвращает детальную информацию о файле"""
    metadata = load_metadata()
    
    if file_id not in metadata:
        return jsonify({"error": "Файл не найден"}), 404
    
    file_info = metadata[file_id]
    
    # Группируем чанки по воркерам
    chunks_by_worker = {}
    for chunk in file_info.get("chunks", []):
        worker_port = chunk.get("worker_port")
        if worker_port in WORKER_PORTS:
            worker_key = f"worker-{WORKER_PORTS.index(worker_port) + 1}"
        else:
            worker_key = f"port-{worker_port}"
        
        if worker_key not in chunks_by_worker:
            chunks_by_worker[worker_key] = []
        
        chunks_by_worker[worker_key].append({
            "index": chunk.get("chunk_index"),
            "id": chunk.get("chunk_id"),
            "size": chunk.get("size"),
            "size_kb": round(chunk.get("size", 0) / 1024, 2)
        })
    
    return jsonify({
        "file_id": file_id,
        "filename": file_info.get("filename"),
        "original_size": file_info.get("original_size"),
        "size_mb": file_info.get("size_mb"),
        "type": file_info.get("content_type", "unknown"),
        "uploaded_at": file_info.get("uploaded_at"),
        "total_chunks": len(file_info.get("chunks", [])),
        "distribution": file_info.get("distribution", {}),
        "chunks_by_worker": chunks_by_worker,
        "workers_used": len(chunks_by_worker)
    })

@app.route('/health', methods=['GET'])
@swag_from({
    'tags': ['system'],
    'summary': 'Проверка здоровья',
    'description': 'Проверяет работоспособность оркестратора',
    'responses': {
        200: {
            'description': 'Система работает',
            'schema': {
                'type': 'object',
                'properties': {
                    'status': {'type': 'string', 'example': 'ok'},
                    'service': {'type': 'string', 'example': 'orchestrator'},
                    'timestamp': {'type': 'string', 'format': 'date-time'}
                }
            }
        }
    }
})
def health():
    """Проверка здоровья оркестратора"""
    return jsonify({
        "status": "ok", 
        "service": "orchestrator",
        "timestamp": datetime.utcnow().isoformat()
    })

@app.route('/', methods=['GET'])
@swag_from({
    'tags': ['system'],
    'summary': 'Информация об API',
    'description': 'Возвращает информацию о доступных эндпоинтах API',
    'responses': {
        200: {
            'description': 'Информация об API',
            'schema': {
                'type': 'object',
                'properties': {
                    'service': {'type': 'string'},
                    'version': {'type': 'string'},
                    'endpoints': {
                        'type': 'object',
                        'additionalProperties': {
                            'type': 'object',
                            'properties': {
                                'method': {'type': 'string'},
                                'path': {'type': 'string'},
                                'description': {'type': 'string'}
                            }
                        }
                    },
                    'workers': {
                        'type': 'array',
                        'items': {'type': 'integer'}
                    },
                    'chunk_size_mb': {'type': 'number', 'format': 'float'}
                }
            }
        }
    }
})
def index():
    """Главная страница с информацией об API"""
    endpoints = {
        "upload": {
            "method": "POST", 
            "path": "/upload",
            "description": "Загрузить файл в распределенное хранилище"
        },
        "list_files": {
            "method": "GET", 
            "path": "/files",
            "description": "Получить список всех файлов"
        },
        "download": {
            "method": "GET", 
            "path": "/download/<file_id>",
            "description": "Скачать файл по ID"
        },
        "workers_status": {
            "method": "GET", 
            "path": "/workers/status",
            "description": "Получить статус всех воркеров"
        },
        "file_info": {
            "method": "GET", 
            "path": "/file/<file_id>/info",
            "description": "Получить детальную информацию о файле"
        },
        "health": {
            "method": "GET", 
            "path": "/health",
            "description": "Проверить здоровье системы"
        }
    }
    
    return jsonify({
        "service": "Distributed File Storage Orchestrator",
        "version": "1.0",
        "documentation": "/apidocs",
        "endpoints": endpoints,
        "workers": WORKER_PORTS,
        "chunk_size_mb": CHUNK_SIZE / (1024 * 1024),
        "min_chunks": MIN_CHUNKS
    })

# === Запуск воркеров и оркестратора ===
if __name__ == '__main__':
    # Запускаем воркеров в отдельных потоках
    print("🚀 Запускаем воркеров...")
    
    for i, port in enumerate(WORKER_PORTS, 1):
        t = threading.Thread(target=run_worker, args=(i, port), daemon=True)
        t.start()
        print(f"  ▶ worker-{i} на порту {port}")
    
    # Даем время воркерам запуститься
    time.sleep(3)
    
    print("\n" + "="*60)
    print("✅ СИСТЕМА ГОТОВА К РАБОТЕ")
    print("="*60)
    print(f"🔧 Оркестратор:  http://localhost:8000")
    print(f"📚 Swagger UI:   http://localhost:8000/apidocs")
    print(f"👷 Воркеры:      {WORKER_PORTS}")
    print(f"💾 Хранилище:    {BASE_DIR.absolute()}")
    print("="*60)
    
    print("\n📡 Доступные эндпоинты:")
    print("  GET  /                    - Информация об API")
    print("  GET  /files              - Список всех файлов")
    print("  GET  /workers/status     - Статус воркеров")
    print("  POST /upload             - Загрузить файл (multipart/form-data)")
    print("  GET  /download/{id}      - Скачать файл")
    print("  GET  /file/{id}/info     - Детальная информация о файле")
    print("  GET  /health             - Проверка здоровья")
    print("  GET  /apidocs            - Swagger UI документация")
    print("\n⚠️  Для загрузки используйте форму с полем 'file'")
    print("="*60 + "\n")
    
    # Запускаем оркестратор
    app.run(host='127.0.0.1', port=8000, debug=False, threaded=True)
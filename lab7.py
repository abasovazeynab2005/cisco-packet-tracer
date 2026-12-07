import socket, threading, time, statistics
 
HOST = "127.0.0.1"   # адрес loopback: клиент и сервер на одном компьютере
 
def make_tcp_listener(port):
    """Создаёт TCP-сокет сервера, который ждёт подключений на порту port."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((HOST, port))
    srv.listen()
    return srv
 
def start_in_background(func, *args):
    """Запускает сервер в отдельном потоке: клиент работает здесь же."""
    t = threading.Thread(target=func, args=args, daemon=True)
    t.start()
    time.sleep(0.3)   # даём серверу время открыть порт
    return t

# --- Добавляем Часть B ниже ---

def tcp_echo_server(port, n_clients=1):
    srv = make_tcp_listener(port)
    print(f"[сервер] жду клиентов на {HOST}:{port}")
    for _ in range(n_clients):
        conn, addr = srv.accept()             # ждём клиента
        print(f"[сервер] подключился клиент {addr}")
        with conn:
            while True:
                data = conn.recv(1024)        # читаем до 1024 байт
                if not data:                  # пусто = клиент закрыл соединение
                    break
                conn.sendall(data)            # отправляем те же байты обратно
        print(f"[сервер] клиент {addr} отключился")
    srv.close()
 
def tcp_client(port, messages):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.connect((HOST, port))               # тройное рукопожатие TCP
        print("[клиент] мой адрес и порт:", s.getsockname())
        for text in messages:
            s.sendall(text.encode("utf-8"))
            reply = s.recv(1024).decode("utf-8")
            print(f"[клиент] отправил {text!r}, получил {reply!r}")
 
# Запуск сервера и клиента на порту 5001
t = start_in_background(tcp_echo_server, 5001, 1)
tcp_client(5001, ["Привет", "Лабораторная работа 7", "Пока"])
t.join(timeout=2)

# --- Часть C. Эхо-сервер и клиент на UDP ---
def udp_echo_server(port, n_messages):
    srv = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((HOST, port))
    print(f"[UDP-сервер] жду датаграммы на {HOST}:{port}")
    for _ in range(n_messages):
        data, addr = srv.recvfrom(65535)      # датаграмма и адрес отправителя
        srv.sendto(data, addr)                # ответ на тот же адрес
    srv.close()
 
def udp_client(port, messages):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(1.0)                     # ждём ответ не дольше 1 секунды
        for text in messages:
            s.sendto(text.encode("utf-8"), (HOST, port))   # без connect()
            try:
                data, addr = s.recvfrom(65535)
                reply = data.decode("utf-8")
                print(f"[UDP-клиент] отправил {text!r}, получил {reply!r}"
                      f" от {addr}")
            except (socket.timeout, ConnectionResetError,
                    ConnectionRefusedError) as e:
                print(f"[UDP-клиент] ответа нет: {type(e).__name__}")
 
# Запуск UDP сервера и клиента
t_udp = start_in_background(udp_echo_server, 5002, 3)
udp_client(5002, ["один", "два", "три"])

# Часть D. Последовательный и многопоточный серверы
def slow_handler(conn):
    """Обслуживает клиента: «думает» 1 секунду, отвечает заглавными буквами."""
    with conn:
        data = conn.recv(1024)
        time.sleep(1.0)                       # имитация долгой работы
        conn.sendall(data.upper())
 
def sequential_server(port, n_clients):
    srv = make_tcp_listener(port)
    for _ in range(n_clients):
        conn, addr = srv.accept()
        slow_handler(conn)                    # остальные клиенты ждут
    srv.close()
 
def threaded_server(port, n_clients):
    srv = make_tcp_listener(port)
    workers = []
    for _ in range(n_clients):
        conn, addr = srv.accept()
        w = threading.Thread(target=slow_handler, args=(conn,))
        w.start()                             # каждый клиент — в своём потоке
        workers.append(w)
    for w in workers:
        w.join()
    srv.close()
 
def one_client(port, name, results):
    t0 = time.perf_counter()
    with socket.create_connection((HOST, port)) as s:
        s.sendall(name.encode("utf-8"))
        s.recv(1024)
    results[name] = time.perf_counter() - t0
 
def run_clients(port, n):
    results = {}
    threads = [threading.Thread(target=one_client,
                                args=(port, f"client{i}", results))
               for i in range(1, n + 1)]
    t0 = time.perf_counter()
    for th in threads:
        th.start()                            # старт почти одновременно
    for th in threads:
        th.join()
    total = time.perf_counter() - t0
    for name in sorted(results):
        print(f"  {name}: ответ через {results[name]:.2f} с")
    print(f"  Всего: {total:.2f} с")
 
print("Последовательный сервер:")
start_in_background(sequential_server, 5003, 5)
run_clients(5003, 5)
print("Многопоточный сервер:")
start_in_background(threaded_server, 5004, 5)
run_clients(5004, 5)

# --- Часть E. Измерение времени приёма-передачи (RTT) ---
def recv_exact(sock, n):
    """Читает из TCP-сокета ровно n байт (TCP может отдать их частями)."""
    buf = b""
    while len(buf) < n:
        part = sock.recv(n - len(buf))
        if not part:
            raise ConnectionError("соединение закрыто")
        buf += part
    return buf
 
def tcp_fixed_echo_server(port, size):
    srv = make_tcp_listener(port)
    conn, _ = srv.accept()
    with conn:
        while True:
            try:
                data = recv_exact(conn, size)
            except ConnectionError:
                break
            conn.sendall(data)
    srv.close()
 
def measure_tcp_rtt(port, size, n):
    start_in_background(tcp_fixed_echo_server, port, size)
    msg = b"x" * size
    rtts = []
    with socket.create_connection((HOST, port)) as s:
        for _ in range(n):
            t0 = time.perf_counter()
            s.sendall(msg)
            recv_exact(s, size)
            rtts.append((time.perf_counter() - t0) * 1000)   # миллисекунды
    return rtts
 
def measure_udp_rtt(port, size, n):
    start_in_background(udp_echo_server, port, n)
    msg = b"x" * size
    rtts, lost = [], 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(1.0)
        for _ in range(n):
            t0 = time.perf_counter()
            s.sendto(msg, (HOST, port))
            try:
                s.recvfrom(65535)
                rtts.append((time.perf_counter() - t0) * 1000)
            except socket.timeout:
                lost += 1
    return rtts, lost
 
def report(name, rtts):
    print(f"{name}: среднее {statistics.mean(rtts):.3f} мс, "
          f"медиана {statistics.median(rtts):.3f} мс, "
          f"мин {min(rtts):.3f} мс, макс {max(rtts):.3f} мс")
 
SIZE, N = 64, 1000
report("TCP", measure_tcp_rtt(5005, SIZE, N))
udp_rtts, lost = measure_udp_rtt(5006, SIZE, N)
report("UDP", udp_rtts)
print("Потеряно UDP-датаграмм:", lost)


# --- Часть F. Измерение пропускной способности TCP ---
def sink_server(port):
    """Принимает данные до конца передачи и сообщает, сколько байт получил."""
    srv = make_tcp_listener(port)
    conn, _ = srv.accept()
    total = 0
    with conn:
        while True:
            data = conn.recv(65536)
            if not data:                      # клиент закончил передачу
                break
            total += len(data)
        conn.sendall(str(total).encode())     # отвечаем числом принятых байт
    srv.close()
 
def measure_throughput(port, total_mb, chunk):
    start_in_background(sink_server, port)
    block = b"x" * chunk
    n_blocks = total_mb * 1024 * 1024 // chunk
    with socket.create_connection((HOST, port)) as s:
        t0 = time.perf_counter()
        for _ in range(n_blocks):
            s.sendall(block)
        s.shutdown(socket.SHUT_WR)            # «я всё отправил», но жду ответ
        received = int(s.recv(64).decode())
        dt = time.perf_counter() - t0
    mbit_s = received * 8 / dt / 1_000_000
    print(f"блок {chunk:>6} Б: принято {received} Б за {dt:.3f} с"
          f" -> {mbit_s:.0f} Мбит/с")
    return mbit_s
 
for i, chunk in enumerate([64, 512, 4096, 65536]):
    measure_throughput(5010 + i, 20, chunk)

    # --- Домашнее задание. Задание 1: Свой сервер (Вариант 1) ---

def service(text):
    """Вариант 1: Переворачивает строку"""
    return text[::-1]

def tcp_service_server(port, n_clients=1):
    srv = make_tcp_listener(port)
    print(f"[TCP-сервер Вариант 1] жду клиентов на {HOST}:{port}")
    for _ in range(n_clients):
        conn, addr = srv.accept()
        with conn:
            while True:
                data = conn.recv(1024)
                if not data:
                    break
                answer = service(data.decode("utf-8"))
                conn.sendall(answer.encode("utf-8"))
    srv.close()

def udp_service_server(port, n_messages):
    srv = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((HOST, port))
    print(f"[UDP-сервер Вариант 1] жду датаграммы на {HOST}:{port}")
    for _ in range(n_messages):
        data, addr = srv.recvfrom(65535)
        answer = service(data.decode("utf-8"))
        srv.sendto(answer.encode("utf-8"), addr)
    srv.close()

# Запускаем TCP-сервер и проверяем на трех сообщениях
t_tcp_var = start_in_background(tcp_service_server, 6010, 1)
tcp_client(6010, ["сеть", "Python", "Азербайджан"])

# Запускаем UDP-сервер и проверяем на трех сообщениях
t_udp_var = start_in_background(udp_service_server, 6011, 3)
udp_client(6011, ["сеть", "Python", "Азербайджан"])

# --- Домашнее задание. Задание 2: Измерения (Вариант 1) ---

print("\n--- Измерения RTT (Вариант 1) ---")
SIZE_V1, N_V1 = 32, 500
report("TCP (32 Б)", measure_tcp_rtt(6012, SIZE_V1, N_V1))
udp_rtts_v1, lost_v1 = measure_udp_rtt(6013, SIZE_V1, N_V1)
report("UDP (32 Б)", udp_rtts_v1)
print("Потеряно UDP-датаграмм:", lost_v1)

# Можете аналогично запустить для 512 и 4096 байт, меняя порты (например, 6014/6015 и 6016/6017)

print("\n--- Измерения пропускной способности TCP (Вариант 1) ---")
for i, chunk in enumerate([128, 1024, 8192, 32768]):
    measure_throughput(6020 + i, 10, chunk)

    
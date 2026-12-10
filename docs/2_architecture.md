# РОЗДІЛ 2. ПРОЄКТУВАННЯ АРХІТЕКТУРИ

## 2.1. Обґрунтування архітектурної структури системи

Усі числові значення цього підрозділу є цільовими значеннями SRS версії 0.2. Вимірювань на стенді ще не проведено, тому значення подано як вимоги, а не як результати.

### 2.1.1. Макростиль: сервісно-орієнтована архітектура на єдиному вузлі

Рішення Roame побудовано як сервісно-орієнтовану архітектуру (SOA) з одним входом: Reverse Proxy і API Gateway приймають усі зовнішні запити, а бізнес-логіку виконують п'ять сервісів (Auth, Recommendation, Geo, Booking, Notification) і два типи фонових обробників Celery (Optimization Worker, Embeddings Worker). Обмін подіями між процесами обмежено одним механізмом: Transactional Outbox (FUN-40). Решта взаємодій є синхронними REST-викликами або чергами Celery. Тому архітектуру не слід називати подієво-керованою: подієвий характер мають лише сповіщення, а критичний шлях «запит → розклад → бронювання» є комбінацією синхронних викликів і однієї асинхронної задачі.

Усі 15 контейнерів C4 рівня 2 розгортаються одним Docker Compose на вузлі з 4 vCPU і 8 GB RAM, сумарний ліміт пам'яті контейнерів не перевищує 6,5 GB (INFRA-01, DC-12). Спільна база PostgreSQL є єдиним сховищем; кожна таблиця має одного власника-сервіс, і доступ до чужих таблиць можливий лише через API власника (принцип 2 підрозділу 2.2.2). Це свідомий компроміс між повною ізоляцією даних мікросервісів і вимогою атомарного бронювання: розподілена транзакція між сервісами або патерн Saga для слотів із фіксованою місткістю дали б проміжні стани, в яких місткість уже списана, а бронювання ще не існує (FUN-17).

Стиль забезпечує нефункціональні вимоги такими технічними рішеннями:

| Вимога SRS | Цільове значення | Архітектурне рішення | Контейнер |
| --- | --- | --- | --- |
| PERF-03 | 202 Accepted за p95 ≤ 100 мс при 50 RPS | Постановка задачі в чергу без зовнішніх викликів; розв'язувач винесено з процесу API (принцип 7) | Recommendation Service, Redis (брокер) |
| PERF-04 | p95 ≤ 10 с для 25 кандидатів; жорсткий ліміт 30 с для 50 кандидатів | CP-SAT в окремому процесі, `num_workers=1`, фіксований `random_seed`, фаза 1 до 20 с, фаза 2 до 10 с | Optimization Worker |
| PERF-01 | p95 ≤ 200 мс, p99 ≤ 500 мс при 300 RPS | Читальні маршрути не залежать від зовнішніх API; Gemini викликає лише Recommendation Service, Mapbox — лише Geo Service | API Gateway, сервіси-власники |
| SCAL-01, SCAL-02 | Масштабування за кількістю worker; частка влучань кешу матриць ≥ 70 % | Stateless worker, закріплені за ядрами; кеш матриць у Redis з TTL 24 год | Optimization Worker, Geo Service, Redis (кеш) |
| REL-01 | При 200 одночасних запитах на слот місткістю C рівно C успішних | Одна транзакція PostgreSQL, атомарне оновлення `booked`, блокування слотів за зростанням `slot_id` (DC-07) | Booking Service |
| REL-03 | 0 втрачених задач при SIGKILL worker | `acks_late`, `task_reject_on_worker_lost`, `visibility_timeout` = 160 с, ідемпотентність за `job_id` | Redis (брокер), Optimization Worker |

Виділення Optimization Worker в окремий процес зумовлено двома вимірюваними причинами. По-перше, CP-SAT завантажує ядро CPU на 10–30 с; у процесі API це заблокувало б обробку запитів і зруйнувало б PERF-01. По-друге, worker масштабується незалежно: SCAL-01 вимагає перевірки ефективності масштабування для N ∈ {1, 2, 3}. Модульний моноліт цих двох вимог не задовольнив би без внутрішніх процесів, які за суттю повторювали б межу контейнера.

### 2.1.2. Патерни мікрорівня

Патерни розглянуто на прикладі Optimization Worker (C4 рівень 3, підрозділ 2.3). Він містить основну доменну логіку проєкту і має найсуворіші вимоги до коректності.

| Патерн | Реалізація | Проблема, яку вирішує |
| --- | --- | --- |
| Ports and Adapters (Hexagonal) | Доменне ядро залежить лише від інтерфейсів `ScheduleSolver`, `TravelTimeProvider`, `JobStore`, `UnitOfWork` (C3-10, C3-13–C3-16) | Жорстка залежність домену від OR-Tools, SQLAlchemy і httpx: без інверсії зміна бібліотеки розв'язувача зачіпала б Use Case і модель задачі |
| Repository, Unit of Work | Job Repository, Unit of Work and Outbox Writer (C3-14, C3-21) | Розмазування SQL по бізнес-логіці; запис результату і події в різних транзакціях |
| Transactional Outbox | Подія `OPTIMIZATION_FINISHED` у таблиці `outbox` у тій самій транзакції, що й результат; публікація виконується контейнером Outbox Relay | Подвійний запис (dual write): збій між записом у базу і публікацією в брокер губив би сповіщення |
| Idempotent Consumer | Use Case не виконує повторно задачу в термінальному статусі | Повторна доставка при семантиці at-least-once (REL-03) дублювала б результат і подію |
| Strategy | Інтерфейс `ScheduleSolver` | Заміна двофазного CP-SAT на евристику без змін у Use Case |
| State | Job State Machine за Додатком C.1 | Недопустимі переходи статусів задачі (наприклад, `SUCCESS` → `RUNNING`) |
| Decorator, Circuit Breaker | Політика стійкості навколо Geo Service Client: таймаути connect 2 с і read 10 с, до 3 повторів із затримкою 1, 2, 4 с і повним jitter; Circuit Breaker відкривається після 5 послідовних помилок, half-open через 30 с (REL-02) | Каскадний збій: без розмикача кожна задача чекала б вичерпання таймаутів і займала б обмежені worker |
| Dependency Injection | Реалізації портів підставляються в точці складання (composition root) | Прихований зв'язок через глобальний стан і імпорти в тестах |
| Observer | Task Error Handler підписаний на сигнали Celery | Розмазана обробка повторів і dead-letter по коду задачі |

У шарі синхронних сервісів тим самим принципом ізоляції є базовий клас репозиторію з фільтром за власником (DC-10): перевірка належності об'єкта зосереджена в одному місці й не залежить від того, чи не забув розробник додати умову в конкретний запит.

Патерни, які свідомо не застосовано:

- **CQRS.** Читання (до 300 RPS) і запис (до 50 RPS на постановку задач) працюють з одним сховищем, а окрема модель читання вимагала б синхронізації з додатковою затримкою. Підстава для перегляду: вимірювання покажуть, що читальні запити не вкладаються в PERF-01 через конкуренцію з транзакціями бронювання.
- **Saga.** Відхилено на користь однієї ACID-транзакції (FUN-17); компенсуючі транзакції для слотів не потрібні, бо відкат транзакції не залишає проміжного стану.
- **Окрема база даних на сервіс.** Відхилено через те саме обмеження атомарності та через ресурс вузла: вісім пулів з'єднань до однієї бази вже є ризиком (питання Q-04), а кілька інстансів PostgreSQL перевищили б ліміт пам'яті 6,5 GB.

### 2.1.3. Компроміси та ризики

| Ризик | Наслідок | Компенсація | Залишковий ризик |
| --- | --- | --- | --- |
| Eventual consistency через Outbox | Сповіщення про бронювання надходить із затримкою; стан бронювання узгоджений одразу | Дедуплікація за `event_id`, затримка від події до доставки p95 ≤ 5 с (REL-07) | Сповіщення можна отримати двічі при збої до підтвердження доставки |
| Єдина точка відмови: Redis (брокер) | При аварії вузла з AOF `everysec` можлива втрата до приблизно 1 с записів | Статус `PENDING` у базі і фоновий процес переведення задач, старших за `time_limit` + 120 с, у `FAILED` (ADR, SEC-07) | Відмовостійкості немає: один вузол, один процес Redis |
| Єдина точка відмови: PostgreSQL і вузол | Недоступність усього рішення | `pg_dump` кожні 12 год, RPO ≤ 12 год, RTO ≤ 1 год (BKP-01) | Високу доступність не забезпечено; це прийнятий ризик кваліфікаційної роботи |
| Спільна база даних | Зв'язність на рівні схеми, 8 пулів з'єднань | Правило одного власника даних; PgBouncer розглядається в Q-04 | Правило підтримується дисципліною, а не обмеженням бази (права ролей не розділено) |
| Піковий потік задач | Черга `optimization` довжиною до 100 задач за 10–30 с на задачу і 3 worker спорожнюється орієнтовно за 6–17 хв (оцінка автора) | Ліміт черги 100 і відповідь 503 `QUEUE_FULL`; не більше 2 активних задач на користувача (REL-06, SEC-07) | При N = 3 і 4 vCPU лишається одне ядро для всіх інших контейнерів; значення N визначає навантажувальний тест (TBD-06) |
| Синхронні REST-виклики Gateway → сервіси | Збій сервісу блокує запити, що його викликають | Таймаути й Circuit Breaker визначено лише для зовнішніх API (REL-02); для внутрішніх викликів політику ще не специфіковано | Відкрите питання: політика стійкості між Gateway і сервісами |
| FinOps: зовнішні API | Витрати і ліміти Gemini та Mapbox | Єдина точка доступу до Mapbox (Matrix: 25 координат, 60 запитів/хв); кеш матриць TTL 24 год; 10 запитів/хв на користувача для LLM-операцій (SEC-03) | Вартість викликів Gemini не оцінено: тарифи і обсяги не зафіксовано |
| Ліцензія Redis | Три ліцензії Redis 8 (AGPLv3, RSALv2, SSPLv1) | Фіксація версії образу; сумісність із Valkey за протоколом RESP (ADR) | Перевірка умов при зміні способу поширення системи |

Підстави для перегляду архітектурних рішень: перехід на кілька вузлів; вимога високої доступності брокера; задачі довші за `visibility_timeout`; потік понад 1000 повідомлень на хвилину.

## 2.2. Контекстне та контейнерне моделювання системи (C4 Model: рівні 1–2)

Підрозділ описує два верхні рівні архітектури Roame за моделлю C4: рівень 1 (System Context) і рівень 2 (Container). Вимоги, на які є посилання, наведено в SRS.

### 2.2.1. Рівень 1. System Context

*Рисунок 2.1. Діаграма System Context. Місце для зображення (експорт із Notion або Mermaid).*

#### Актори

| Актор | Роль у системі | Пов'язані вимоги |
| --- | --- | --- |
| Мандрівник (`traveler`) | Формує запит на подорож природною мовою, отримує розклад, підтверджує маршрут, бронює, скасовує бронювання, залишає відгук | FUN-05, FUN-09, FUN-17, FUN-20 |
| Власник закладу (`owner`) | Створює і змінює заклад, ресурси та слоти, створює облікові записи персоналу | FUN-16, FUN-23, FUN-27 |
| Персонал закладу (`staff`) | Підтверджує візит гостя (перехід бронювання в `COMPLETED`) | FUN-19 |

Роль `staff` не створюється самореєстрацією (FUN-01); обліковий запис створює `owner` (FUN-23).

#### Система і зовнішні системи

| Елемент | Тип | Призначення | Пов'язані вимоги |
| --- | --- | --- | --- |
| Roame | Система | Вебплатформа планування подорожей: інтерпретація наміру, відбір кандидатів, побудова розкладу, резервування ресурсів, сповіщення | усі FUN і NFR |
| Google Gemini API | Зовнішня система | Структурування запиту в `TripRequest`; генерація embeddings розмірності 768 (`gemini-embedding-2`) | FUN-05, FUN-07, FUN-30 |
| Mapbox API | Зовнішня система | Геокодування адрес (`permanent=true`), матриці часу переміщення, геометрія маршруту, тайли карти | FUN-13, FUN-14, FUN-15 |
| Telegram Bot API | Зовнішня система | Доставка сповіщень і нагадувань; прив'язка акаунта командою `/start` | FUN-21, FUN-22, FUN-41 |

#### Специфікація зв'язків рівня 1

| № | Джерело | Приймач | Призначення взаємодії | Протокол |
| --- | --- | --- | --- | --- |
| C1-01 | Мандрівник | Roame | Подорож, бронювання | HTTPS |
| C1-02 | Власник закладу | Roame | Заклад, слоти | HTTPS |
| C1-03 | Персонал закладу | Roame | Підтверджує візит | HTTPS |
| C1-04 | Roame | Google Gemini API | Наміри | HTTPS / REST |
| C1-05 | Roame | Mapbox API | Карти | HTTPS / REST |
| C1-06 | Roame | Telegram Bot API | Сповіщення | HTTPS / REST (Bot API) |

Завантаження тайлів карти браузером мандрівника безпосередньо з Mapbox (Mapbox GL JS) показано на діаграмі 2а, зв'язок C2а-01. Доставка сповіщень користувачам каналом Telegram відбувається поза системою Roame після виклику Bot API (C1-06); окремі зв'язки «Telegram → користувач» не показано.

### 2.2.2. Рівень 2. Container

Контейнерна діаграма складається з трьох представлень (views) однієї й тієї самої архітектури. Поділ потрібен лише для читабельності: 15 контейнерів і понад 40 зв'язків на одному полотні зливаються в нерозбірливу схему. Кожен контейнер і кожен зв'язок належить принаймні одному представленню. Елементи, спільні для кількох представлень (PostgreSQL, Redis, брокер, Geo Service), показано в кожному з них, у яких вони беруть участь.

| Представлення | Зміст | Контейнери |
| --- | --- | --- |
| 2а. Синхронний шлях запитів | Шлях запиту від браузера через Reverse Proxy і API Gateway до сервісів і PostgreSQL | React SPA, Reverse Proxy, API Gateway, Auth, Recommendation, Booking, Geo, PostgreSQL, Redis (кеш), Prometheus |
| 2б. Зовнішні API, оптимізація, embeddings | Виклики Gemini і Mapbox, черги Celery, Optimization Worker і Embeddings Worker | Geo, Recommendation, Booking, Embeddings Worker, Optimization Worker, Redis (брокер), PostgreSQL |
| 2в. Події і сповіщення | Transactional Outbox, доставка в Telegram, прив'язка акаунта | API Gateway, Notification Service, Outbox Relay, Optimization Worker, Booking, Redis (брокер), PostgreSQL |

#### Представлення 2а. Синхронний шлях запитів

*Рисунок 2.2. Контейнерна діаграма, представлення 2а. Місце для зображення.*

| № | Джерело | Приймач | Призначення взаємодії | Протокол |
| --- | --- | --- | --- | --- |
| C2а-01 | React SPA | Mapbox API | Тайли карти | HTTPS |
| C2а-02 | Мандрівник | React SPA | Використовує | HTTPS |
| C2а-03 | Власник закладу | React SPA | Використовує | HTTPS |
| C2а-04 | Персонал закладу | React SPA | Використовує | HTTPS |
| C2а-05 | React SPA | Reverse Proxy | API | HTTPS / REST |
| C2а-06 | Reverse Proxy | API Gateway | Проксіює /v1 | HTTP/1.1 |
| C2а-07 | API Gateway | Redis, кеш | Лічильники | RESP / TCP |
| C2а-08 | API Gateway | Auth Service | Автентифікація, профіль | REST / HTTP, JSON |
| C2а-09 | API Gateway | Recommendation Service | /v1/trips, /v1/jobs | REST / HTTP, JSON |
| C2а-10 | API Gateway | Booking Service | Бронювання, заклади | REST / HTTP, JSON |
| C2а-11 | API Gateway | Geo Service | Геометрія маршруту | REST / HTTP, JSON |
| C2а-12 | Auth Service | PostgreSQL | Користувачі, refresh-токени | SQL / TCP |
| C2а-13 | Recommendation Service | PostgreSQL | ANN-пошук, запис задачі | SQL / TCP |
| C2а-14 | Booking Service | PostgreSQL | Бронювання і outbox, одна транзакція | SQL / TCP |
| C2а-15 | Booking Service | Geo Service | Адреса | REST / HTTP |
| C2а-16 | Geo Service | Redis, кеш | Кеш матриць, TTL 24 год | RESP / TCP |

Контейнер Prometheus опитує кінцеві точки `/metrics` усіх сервісів і worker за протоколом HTTP (pull, інтервал вимірювання задає конфігурація Prometheus). Вісім зв'язків «Prometheus → контейнер» на діаграмі не показано: вони перетворюють схему на «павутину» й не несуть архітектурної інформації понад цей абзац. Перелік: API Gateway, Auth, Recommendation, Geo, Booking, Notification, Optimization Worker, Embeddings Worker; протокол HTTP, scrape (INFRA-02).

#### Представлення 2б. Зовнішні API, оптимізація розкладу і embeddings

*Рисунок 2.3. Контейнерна діаграма, представлення 2б. Місце для зображення.*

| № | Джерело | Приймач | Призначення взаємодії | Протокол |
| --- | --- | --- | --- | --- |
| C2б-01 | Geo Service | Mapbox API | Карти, Matrix | HTTPS / REST |
| C2б-02 | Embeddings Worker | Google Gemini API | Embeddings | HTTPS / REST |
| C2б-03 | Recommendation Service | Google Gemini API | Наміри, embedding | HTTPS / REST |
| C2б-04 | Recommendation Service | Redis, брокер | Задача optimization | Celery / RESP |
| C2б-05 | Booking Service | Redis, брокер | Задача embeddings | Celery / RESP |
| C2б-06 | Optimization Worker | Redis, брокер | Задачі | Celery / RESP |
| C2б-07 | Optimization Worker | PostgreSQL | Дані | SQL / TCP |
| C2б-08 | Optimization Worker | Geo Service | Матриця | REST / HTTP |
| C2б-09 | Embeddings Worker | Redis, брокер | Задачі | Celery / RESP |
| C2б-10 | Embeddings Worker | PostgreSQL | Вектори | SQL / TCP |

Поле «Дані» в зв'язку C2б-07 означає читання кандидатів, запис результату розкладу і запис події в `outbox` в одній транзакції (FUN-40).

#### Представлення 2в. Події і сповіщення

*Рисунок 2.4. Контейнерна діаграма, представлення 2в. Місце для зображення.*

| № | Джерело | Приймач | Призначення взаємодії | Протокол |
| --- | --- | --- | --- | --- |
| C2в-01 | API Gateway | Notification Service | Прив'язка | REST / HTTP |
| C2в-02 | Notification Service | Telegram Bot API | Сповіщення, /start (long polling) | HTTPS / REST (Bot API) |
| C2в-03 | Notification Service | Redis, брокер | Події | Celery / RESP |
| C2в-04 | Notification Service | PostgreSQL | chat_id, згода | SQL / TCP |
| C2в-05 | Outbox Relay | Redis, брокер | Публікація | Celery / RESP |
| C2в-06 | Outbox Relay | PostgreSQL | Читає outbox | SQL / TCP |
| C2в-07 | Optimization Worker | PostgreSQL | Запис | SQL / TCP |
| C2в-08 | Booking Service | PostgreSQL | Запис | SQL / TCP |

Поле «Запис» у зв'язках C2в-07 і C2в-08 означає запис результату (зміни стану) і події в таблицю `outbox` в одній транзакції PostgreSQL. Контейнер Outbox Relay читає неопубліковані події з `outbox` і публікує їх у чергу `notifications`; Notification Service споживає чергу і викликає Telegram Bot API.

#### Контейнери

Контейнер означає окремо розгортуваний процес або сховище даних. Усі контейнери, крім React SPA (виконується в браузері), запускаються як сервіси Docker Compose на єдиному вузлі (4 vCPU, 8 GB RAM).

| Контейнер | Технологія | Відповідальність | Основні вимоги |
| --- | --- | --- | --- |
| React SPA | TypeScript, React, Vite, Mapbox GL JS | Інтерфейс у браузері; відображення маршруту на карті | FUN-15 |
| Reverse Proxy | nginx або Caddy (TBD-10) | Завершення TLS 1.3, HSTS, роздача SPA, єдиний origin для SPA і API | SEC-02, SEC-04 |
| API Gateway | Python, FastAPI | Перевірка JWT і CSRF, перевірка ролі за матрицею «роль × маршрут», rate limiting, маршрутизація `/v1` | FUN-03, SEC-01, SEC-03 |
| Auth Service | Python, FastAPI | Реєстрація, login, refresh з ротацією, logout, профіль, облікові записи `staff`, видалення облікового запису | FUN-01, FUN-02, FUN-23–FUN-26, FUN-29, SEC-05 |
| Recommendation Service | Python, FastAPI, Pydantic | Перетворення запиту в `TripRequest`, редакція PII, ANN-пошук кандидатів, постановка і статус задач оптимізації | FUN-05, FUN-06, FUN-08, FUN-09, FUN-11, FUN-30, FUN-35, PRIV-01 |
| Geo Service | Python, FastAPI | Єдина точка доступу до Mapbox: геокодування, матриці часу з тайлінгом, Directions; кеш матриць | FUN-13, FUN-14, FUN-15, SCAL-02 |
| Booking Service | Python, FastAPI, SQLAlchemy | Заклади, ресурси, слоти, підтвердження маршруту, бронювання, відгуки; запис подій в outbox у тій самій транзакції | FUN-16–FUN-20, FUN-27, FUN-28, FUN-37–FUN-40, FUN-42, REL-01 |
| Optimization Worker | Python, Celery, OR-Tools CP-SAT | Побудова розкладу TOPTW у два етапи; запис результату і події `OPTIMIZATION_FINISHED` в одній транзакції | FUN-10, FUN-12, FUN-32–FUN-34, PERF-04, SCAL-01 |
| Embeddings Worker | Python, Celery | Генерація і запис векторів закладів; переіндексація при зміні моделі | FUN-07, FUN-31 |
| Outbox Relay | Python | Читання таблиці `outbox` і публікація подій у чергу `notifications` | FUN-40, REL-07 |
| Notification Service | Python, FastAPI, aiogram | Споживання подій, надсилання сповіщень і нагадувань, прив'язка Telegram, відкликання згоди | FUN-21, FUN-22, FUN-41, FUN-43 |
| PostgreSQL | PostgreSQL, pgvector (HNSW), cube, earthdistance | Реляційні дані, вектори `vector(768)`, outbox, статуси задач | FUN-08, FUN-17, FUN-40 |
| Redis, брокер | Redis, `noeviction`, AOF | Черги Celery: `optimization`, `embeddings`, `notifications` | REL-03, REL-05, REL-06 |
| Redis, кеш | Redis, `allkeys-lru` | Кеш матриць часу переміщення (TTL 24 год), лічильники rate limiting | SCAL-02, SEC-03, REL-05 |
| Prometheus | Prometheus | Збір метрик `/metrics` з восьми сервісів | INFRA-02 |

#### Принципи розподілу відповідальності

1. **Один шлюз.** Зовнішні запити проходять через Reverse Proxy і API Gateway. Сервіси бізнес-логіки не публікуються назовні (SEC-09).
2. **Один власник даних.** Кожна доменна область має один сервіс-власник: користувачі та токени — Auth Service; заклади, ресурси, слоти, бронювання — Booking Service; запити, кандидати, задачі оптимізації — Recommendation Service і Optimization Worker. Спільна база даних PostgreSQL використовується як єдине сховище; доступ до таблиць іншого домену здійснюється лише через API власника.
3. **Єдина точка доступу до Mapbox.** Тільки Geo Service виконує серверні виклики Mapbox; це ізолює ліміти (Matrix: 25 координат, 60 запитів/хв) і кеш матриць в одному місці.
4. **Бронювання в одній транзакції.** Підтвердження маршруту виконується однією ACID-транзакцією PostgreSQL у Booking Service; компенсуючі транзакції (Saga) не застосовуються (FUN-17).
5. **Transactional Outbox.** Подія записується в таблицю `outbox` у тій самій транзакції, що й зміна стану; Outbox Relay публікує її в брокер (FUN-40). Це виключає втрату сповіщення при збої між записом у базу і публікацією.
6. **Два інстанси Redis.** Брокер (без витіснення, AOF) і кеш (витіснення LRU) розділені, щоб тиск на пам'ять кешу не призводив до втрати задач (REL-05).
7. **Важке обчислення поза API.** CP-SAT виконується лише в Optimization Worker (`num_workers=1`); API-контейнери не блокуються розв'язувачем (PERF-04).

### 2.2.3. Трасування SRS до контейнерів

| Контейнер | Функціональні вимоги | Нефункціональні вимоги |
| --- | --- | --- |
| React SPA | FUN-15 | SEC-04 |
| Reverse Proxy | — | SEC-02, SEC-04 |
| API Gateway | FUN-03 (перевірка ролі), FUN-04 (перевірка власності в сервісах-власниках) | SEC-01, SEC-03, SEC-06, SEC-07, REL-06 |
| Auth Service | FUN-01, 02, 23, 24, 25, 26, 29 | SEC-01, SEC-02, SEC-05, PRIV-04 |
| Recommendation Service | FUN-05, 06, 08, 09, 11, 30, 35, 36 | PERF-01, 02, 03, PRIV-01, PRIV-02, SEC-08, REL-04 |
| Geo Service | FUN-13, 14, 15 | SCAL-02, REL-02, SEC-08 |
| Booking Service | FUN-16, 17, 18, 19, 20, 27, 28, 37, 38, 39, 40, 42 | PERF-06, REL-01, SEC-10 |
| Optimization Worker | FUN-10, 12, 32, 33, 34 | PERF-04, PERF-05, SCAL-01, REL-03 |
| Embeddings Worker | FUN-07, 31 | REL-02, REL-03 |
| Outbox Relay | FUN-40 | REL-07 |
| Notification Service | FUN-21, 22, 41, 43 | REL-07, PRIV-03 |
| PostgreSQL | дані всіх FUN | SEC-09, BKP-01 |
| Redis, брокер | — | REL-03, REL-05, REL-06 |
| Redis, кеш | — | SCAL-02, SEC-03, REL-05 |
| Prometheus | — | INFRA-02 |

Перевірка охоплення: усі 43 функціональні вимоги відображені принаймні на один контейнер.

### 2.2.4. Відкриті питання архітектури

| № | Питання | Вплив | Стан |
| --- | --- | --- | --- |
| Q-01 | Продукт Reverse Proxy: nginx, Caddy або Traefik | Конфігурація TLS і CSRF | TBD-10 |
| Q-02 | Планувальник нагадувань (FUN-22) на рівні 2 не виділено окремим контейнером | Нагадування за T−60 хв потребують періодичного запуску (Celery beat або відкладені задачі) | Передано на рев'ю |
| Q-03 | Резервне копіювання (BKP-01, `pg_dump` кожні 12 год) на рівні 2 не показано | Потрібен контейнер або завдання за розкладом | Передано на рев'ю |
| Q-04 | Пул з'єднань PostgreSQL (PgBouncer) не включено | 8 сервісів із власними пулами на одному вузлі | Передано на рев'ю |
| Q-05 | Агрегація журналів не виділена | Журнали пишуться у stdout у форматі JSON (PRIV-03) | Передано на рев'ю |

## 2.3. Компонентне моделювання та опис серверного ядра (C4 Model: рівень 3)

Для компонентного моделювання обрано контейнер **Optimization Worker** (Python, Celery, OR-Tools CP-SAT). Контейнер містить основне обчислювальне навантаження проєкту (розв'язання задачі TOPTW у дві фази), реалізує складну доменну логіку (обмеження, мапінг балів, пояснення недосяжності), взаємодіє з трьома іншими контейнерами (брокер, база даних, Geo Service) і має найсуворіші нефункціональні вимоги до коректності й відмовостійкості (PERF-04, REL-02, REL-03, REL-06). Контейнер розташовано на діаграмах 2б і 2в рівня 2 (підрозділ 2.2).

Структура компонентів відповідає архітектурі портів і адаптерів (Hexagonal / Clean Architecture): доменне ядро не залежить від OR-Tools, SQLAlchemy та httpx; залежності спрямовано всередину через інтерфейси (Dependency Inversion). Для API Gateway, Auth Service, Booking Service і Recommendation Service діаграм рівня 3 не будувалося; їхні механізми захисту описано в підрозділі 2.4 на рівні контейнерів C4 рівня 2.

*Рисунок 2.5. Діаграма компонентів Optimization Worker (C4 рівень 3). Місце для зображення.*

### 2.3.1. Компоненти

**Вхідний шар (Inbound)**

| Компонент | Технологія | Роль |
| --- | --- | --- |
| Task Consumer | Celery task `optimize_schedule(job_id)` | Приймає повідомлення з черги `optimization`. Параметри DC-05: `acks_late=True`, `task_reject_on_worker_lost=True`, `prefetch_multiplier=1`, `soft_time_limit=35`, `time_limit=40`. Повідомлення містить лише `job_id`; параметри задачі завантажуються з бази даних |
| Payload Validator | Pydantic v2, `extra="forbid"` | Перевіряє, що повідомлення містить єдине поле `job_id` у форматі UUID; відхиляє сторонні поля і некоректні значення (SEC-06) |
| Task Error Handler | Celery signals `task_failure`, `task_retry` (патерн Observer) | Виконує до 3 повторів з експоненційною затримкою, після вичерпання передає задачу в dead-letter чергу, переводить задачу в статус `FAILED`, збільшує метрику збоїв (REL-06) |
| Telemetry Middleware | structlog (JSON), `prometheus_client` | Додає `correlation_id` у кожен запис журналу, веде лише `user_id` і `correlation_id` як ідентифікатори (PRIV-03), експонує `/metrics` і гістограми тривалості (INFRA-02). Інструментація застосовується до всіх компонентів через декоратори і сигнали Celery; зв'язки з кожним компонентом на діаграмі не показано |

**Шар застосунку (Application)**

| Компонент | Технологія | Роль |
| --- | --- | --- |
| Optimize Schedule Use Case | Python | Оркеструє сценарій: завантаження задачі, перевірка ідемпотентності (задача в термінальному статусі повторно не виконується), перехід у `RUNNING`, побудова екземпляра, розв'язання, мапінг результату, збереження результату і події `OPTIMIZATION_FINISHED` в одній транзакції; встановлення часу дійсності розкладу за TTL (FUN-36). Залежить лише від інтерфейсів із компонента Ports |
| Problem Builder | Python | Збирає екземпляр TOPTW із кандидатів, слотів і матриці часу переміщення; виключає дуги зі значенням `null` і недосяжні точки (FUN-34); при недоступності Geo Service застосовує оцінку за формулою Гаверсина і встановлює `degraded=true` (REL-04) |
| Result Mapper | Python, Pydantic v2 | Перетворює доменні об'єкти (розклад, перелік конфліктів) на DTO `ScheduleResult` із полями `solver_status` кожної фази, `degraded`, `conflicts` (FUN-11, FUN-12) |

**Ядро (Domain)**

| Компонент | Технологія | Роль |
| --- | --- | --- |
| Ports | Python `typing.Protocol` | Інтерфейси: `ScheduleSolver`, `TravelTimeProvider`, `JobStore`, `UnitOfWork`. Визначають межу між ядром і інфраструктурою |
| Job State Machine | Python | Допустимі переходи статусів `PENDING`, `RUNNING`, `SUCCESS`, `INFEASIBLE`, `TIMEOUT`, `FAILED` за Додатком C; відхиляє недопустимі переходи (FUN-11) |
| Score Policy | Python | Обчислює `score′ = round(S · (cos − τ))`; при відмові Gemini підставляє нормалізований `ts_rank` (FUN-32, FUN-35) |
| TOPTW Domain Model | Python, без залежності від OR-Tools | Сутності `Candidate`, `Slot`, `Instance`, `Schedule`, `ConflictSet`; інваріанти екземпляра |

**Інфраструктурний шар (Outbound)**

| Компонент | Технологія | Роль |
| --- | --- | --- |
| Job Repository | SQLAlchemy | Реалізує `JobStore`: читає параметри задачі та кандидатів, оновлює статус і результат у `optimization_jobs` |
| Unit of Work and Outbox Writer | SQLAlchemy | Реалізує `UnitOfWork`: записує результат і подію `OPTIMIZATION_FINISHED` у таблицю `outbox` в одній транзакції (FUN-40) |
| Geo Service Client | httpx | Реалізує `TravelTimeProvider`: REST-виклик Geo Service. Політика стійкості (декоратор): таймаути connect 2 с і read 10 с, до 3 повторів із затримкою 1, 2, 4 с і повним jitter, Circuit Breaker відкривається після 5 послідовних помилок і переходить у half-open через 30 с (REL-02) |
| Two-Phase Solver | OR-Tools CP-SAT | Реалізує `ScheduleSolver`: фаза 1 (≤ 20 с) максимізує сумарний бал, фаза 2 (≤ 10 с) мінімізує час переміщення за умови Z1 ≥ ⌈(1 − ε) · Z1\*⌉; `num_workers=1`, фіксований `random_seed`. Стан CP-SAT `UNKNOWN` відображається на `TIMEOUT` (FUN-32, PERF-04) |
| CP-SAT Model Builder | OR-Tools | Створює змінні вибору точок, інтервали візитів і обмеження (а)–(є) з FUN-33; кожне обмеження пов'язане з assumption-літералом |
| Conflict Explainer | OR-Tools | При статусі `INFEASIBLE` виділяє достатню множину assumption-літералів і формує `[{constraint_id, type, entities}]` (FUN-12) |

### 2.3.2. Специфікація зв'язків

Внутрішньопроцесні виклики виконуються в межах одного процесу Python; мережеві протоколи вказано лише для взаємодії з іншими контейнерами. Позначка «DI» означає впровадження залежності через конструктор: конкретні реалізації інтерфейсів підставляються в точці складання (composition root) контейнера.

| № | Джерело | Приймач | Призначення | Тип взаємодії / протокол |
| --- | --- | --- | --- | --- |
| C3-01 | Redis, брокер | Task Consumer | Доставляє задачу | Celery / RESP |
| C3-02 | Task Consumer | Payload Validator | Повідомлення | Виклик |
| C3-03 | Payload Validator | Task Error Handler | Виняток | Observer |
| C3-04 | Task Error Handler | Telemetry Middleware | Збій | Виклик |
| C3-05 | Payload Validator | Optimize Schedule Use Case | Команда | DI, виклик |
| C3-06 | Task Error Handler | Optimize Schedule Use Case | mark_failed | DI, виклик |
| C3-07 | Optimize Schedule Use Case | Result Mapper | Мапінг | Виклик |
| C3-08 | Optimize Schedule Use Case | Problem Builder | Екземпляр | DI, виклик |
| C3-09 | Optimize Schedule Use Case | Job State Machine | Перевіряє перехід | Виклик |
| C3-10 | Optimize Schedule Use Case | Ports | Залежить від інтерфейсів | Dependency Inversion |
| C3-11 | Problem Builder | Score Policy | Рахує бали | Виклик |
| C3-12 | Problem Builder | TOPTW Domain Model | Створює Instance | Фабрика |
| C3-13 | Job Repository | Ports | Реалізує JobStore | Інтерфейс |
| C3-14 | Unit of Work and Outbox Writer | Ports | Реалізує UnitOfWork | Інтерфейс |
| C3-15 | Geo Service Client | Ports | Реалізує TravelTimeProvider | Інтерфейс |
| C3-16 | Two-Phase Solver | Ports | Реалізує ScheduleSolver | Інтерфейс |
| C3-17 | Two-Phase Solver | CP-SAT Model Builder | Модель | Виклик |
| C3-18 | Two-Phase Solver | Conflict Explainer | При INFEASIBLE | Виклик |
| C3-19 | CP-SAT Model Builder | TOPTW Domain Model | Читає Instance | Виклик |
| C3-20 | Job Repository | PostgreSQL | Читає і пише задачі | SQL / TCP |
| C3-21 | Unit of Work and Outbox Writer | PostgreSQL | Одна транзакція | SQL / TCP |
| C3-22 | Geo Service Client | Geo Service | Матриця часу | REST / HTTP, JSON |

### 2.3.3. Застосовані принципи і патерни

| Принцип або патерн | Де застосовано |
| --- | --- |
| Dependency Inversion | Use Case і Problem Builder залежать від інтерфейсів Ports; Two-Phase Solver, Geo Service Client, Job Repository і Unit of Work реалізують ці інтерфейси (C3-13–C3-16) |
| Ports and Adapters (Hexagonal) | Вхідні адаптери (Task Consumer) і вихідні адаптери (репозиторій, клієнти, розв'язувач) відокремлені від ядра |
| Repository, Unit of Work | Job Repository, Unit of Work and Outbox Writer |
| Transactional Outbox | Результат і подія зберігаються в одній транзакції (FUN-40); публікацію виконує контейнер Outbox Relay |
| Observer | Task Error Handler підписаний на сигнали Celery |
| Decorator | Політика стійкості обгортає виклики Geo Service Client |
| State | Job State Machine інкапсулює допустимі переходи статусів |
| Strategy | Інтерфейс `ScheduleSolver` дозволяє замінити розв'язувач (наприклад, на евристику) без зміни Use Case |
| Idempotent Consumer | Use Case перевіряє статус задачі перед виконанням (REL-03) |

### 2.3.4. Шлях даних: Inbound → Core → Outbound

1. **Inbound.** Task Consumer приймає повідомлення з черги `optimization` (C3-01). Повідомлення містить лише `job_id`. Параметри Celery за DC-05: `acks_late=True`, `task_reject_on_worker_lost=True`, `worker_prefetch_multiplier=1`, `soft_time_limit=35` с, `time_limit=40` с.
2. Payload Validator (Pydantic v2, `extra="forbid"`) пропускає єдине поле `job_id` у форматі UUID (C3-02). Сторонні поля й некоректні значення відхиляються (SEC-06); виняток передається в Task Error Handler (C3-03).
3. **Application.** Optimize Schedule Use Case (C3-05) через порт `JobStore` завантажує задачу. Задача в термінальному статусі повторно не розв'язується: повідомлення підтверджується без дії (Idempotent Consumer). Інакше Job State Machine дозволяє перехід `PENDING` → `RUNNING` (C3-09).
4. Problem Builder (C3-08) збирає екземпляр TOPTW: кандидати й слоти з `JobStore`, бали від Score Policy (`score′ = round(S · (cos − τ))`, C3-11), матриця часу переміщення через порт `TravelTimeProvider`. Дуги з `null` і недосяжні точки виключаються (FUN-34). Якщо Geo Service недоступний, застосовується оцінка за формулою Гаверсина, а результат позначається `degraded=true`.
5. **Core → Outbound.** Порт `ScheduleSolver` реалізує Two-Phase Solver. CP-SAT Model Builder створює модель з обмеженнями (а)–(є) із FUN-33; фаза 1 триває до 20 с, фаза 2 — до 10 с; параметри `num_workers=1` і фіксований `random_seed` роблять результат відтворюваним. Стан CP-SAT `UNKNOWN` відображається на `TIMEOUT`; при `INFEASIBLE` Conflict Explainer формує перелік `[{constraint_id, type, entities}]` (FUN-12).
6. Result Mapper перетворює доменні об'єкти на DTO `ScheduleResult` із `solver_status` кожної фази, `degraded` і `conflicts` (C3-07).
7. Unit of Work and Outbox Writer в одній транзакції PostgreSQL оновлює статус задачі, записує маршрут (при `SUCCESS`) і подію `OPTIMIZATION_FINISHED` у таблицю `outbox` (C3-21, FUN-40). Лише після COMMIT повідомлення підтверджується брокеру.
8. **Помилки.** Task Error Handler виконує до 3 повторів з експоненційною затримкою 2^(a − 1) с, де a — номер спроби. Після вичерпання повторів задача публікується в чергу `optimization.dead`, отримує статус `FAILED`, а лічильник збоїв збільшується (REL-06).

### 2.3.5. Шари, інтерфейси та інваріанти

| Шар | Компоненти | Інтерфейс | Інваріант |
| --- | --- | --- | --- |
| Inbound | Task Consumer, Payload Validator, Task Error Handler, Telemetry Middleware | Повідомлення Celery з єдиним полем `job_id`; сигнали Celery | У повідомленні немає параметрів задачі, тому підміна параметрів через брокер неможлива. Журнали містять лише `user_id` і `correlation_id` (PRIV-03) |
| Application | Optimize Schedule Use Case, Problem Builder, Result Mapper | Порти `JobStore`, `TravelTimeProvider`, `ScheduleSolver`, `UnitOfWork` | Залежить лише від портів. Задача в термінальному статусі не виконується повторно. Результат і подія записуються в одній транзакції |
| Domain | Ports, Job State Machine, Score Policy, TOPTW Domain Model | `typing.Protocol`, сутності `Candidate`, `Slot`, `Instance`, `Schedule`, `ConflictSet` | Модуль не імпортує `ortools`, `sqlalchemy`, `httpx`. Допустимі лише переходи статусів із Додатка C.1 |
| Outbound | Job Repository, Unit of Work and Outbox Writer, Geo Service Client, Two-Phase Solver, CP-SAT Model Builder, Conflict Explainer | Реалізації портів (C3-13–C3-16) | Єдиний шар, що знає про SQL, HTTP і OR-Tools. Geo Service Client працює з таймаутами connect 2 с і read 10 с, до 3 повторів (1, 2, 4 с, повний jitter); Circuit Breaker відкривається після 5 помилок поспіль і переходить у half-open через 30 с (REL-02) |

### 2.3.6. Ізоляція доменної логіки від інфраструктури

Доменні об'єкти й Use Case не залежать від бібліотек розв'язувача, ORM і HTTP-клієнта: залежності спрямовано всередину через інтерфейси (C3-10, C3-13–C3-16), а конкретні реалізації підставляються в точці складання контейнера. Завдяки цьому заміна розв'язувача (патерн Strategy) і тестування Use Case без бази даних та Mapbox не потребують змін у ядрі. Автоматичну перевірку відсутності заборонених імпортів у доменному модулі пропонується додати до набору CI-перевірок (MNT-01); у SRS версії 0.2 такої вимоги немає.

### 2.3.7. Захист на рівні сервісу

Optimization Worker не приймає запитів від користувачів і не має HTTP-маршрутів для виконання бізнес-операцій, тому JWT-перевірка й перевірка ролі виконуються в API Gateway (FUN-03). Захист на рівні worker:

1. Повідомлення в черзі містить лише `job_id` (UUID); усі параметри завантажуються з бази даних, тому підміна параметрів через брокер неможлива (Payload Validator, SEC-06).
2. Доступ до брокера обмежено мережею `data` (SEC-09).
3. Відповіді Geo Service валідуються за схемою (координати, невід'ємний час переміщення) до побудови моделі (SEC-08).
4. Журнали не містять тексту запиту користувача і персональних даних (PRIV-03).

### 2.3.8. Трасування SRS до компонентів

| Вимога | Компоненти |
| --- | --- |
| FUN-10 | Task Consumer, Optimize Schedule Use Case, Two-Phase Solver |
| FUN-11 | Job State Machine, Job Repository, Result Mapper, Task Error Handler |
| FUN-12 | Conflict Explainer, CP-SAT Model Builder, Result Mapper |
| FUN-14 | Geo Service Client, Problem Builder |
| FUN-32 | Score Policy, Two-Phase Solver |
| FUN-33 | CP-SAT Model Builder, TOPTW Domain Model |
| FUN-34 | Problem Builder |
| FUN-35 | Score Policy, Result Mapper |
| FUN-36 | Optimize Schedule Use Case |
| FUN-40 | Unit of Work and Outbox Writer |
| PERF-04, PERF-05 | Two-Phase Solver, CP-SAT Model Builder |
| SCAL-01 | Task Consumer (stateless, ідемпотентна обробка), Optimize Schedule Use Case |
| REL-02, REL-04 | Geo Service Client, Problem Builder |
| REL-03 | Task Consumer, Optimize Schedule Use Case |
| REL-06 | Task Error Handler |
| SEC-06, SEC-08 | Payload Validator, Geo Service Client |
| INFRA-02, PRIV-03 | Telemetry Middleware |

### 2.3.9. Відкриті питання

| № | Питання | Стан |
| --- | --- | --- |
| Q-06 | Фоновий процес переведення застарілих задач (`PENDING`, `RUNNING` старші за `time_limit` + 120 с) у `FAILED` (SEC-07) на діаграмі не показано; потрібен планувальник (Celery beat) | Передано на аудит |
| Q-07 | Місце оцінки Гаверсина (Problem Builder чи окремий компонент `FallbackTravelTime`) | Передано на аудит |
| Q-08 | Зв'язок Telemetry Middleware з іншими компонентами не показано (наскрізна функція) | Передано на аудит |

## 2.4. Контур безпеки програмного рішення (Application Security)

Підрозділ описує інженерні засоби захисту, прив'язані до контейнерів C4 рівня 2. Класифікацію загроз подано за OWASP Top 10:2025. Значення параметрів узято з SRS версії 0.2; рішення, яких у SRS немає, позначено явно.

### 2.4.1. Ланцюжок перевірок запиту

Кожен запит проходить три рівні перевірок. Порядок фіксований: пізніший рівень не виконується, якщо попередній відхилив запит.

| Рівень | Контейнер | Перевірка | Відповідь при відмові | Вимога |
| --- | --- | --- | --- | --- |
| 1 | Reverse Proxy | TLS 1.3, HSTS (`max-age` ≥ 15552000), заголовки `Content-Security-Policy`, `X-Content-Type-Options: nosniff`, `Referrer-Policy`; обмеження розміру тіла | 413 | SEC-02, SEC-04 |
| 2 | API Gateway | Підпис і строк дії JWT (ES256) → `Origin` або `Sec-Fetch-Site` і `X-CSRF-Token` → роль за матрицею «роль × маршрут» → rate limiting | 401, 403, 429 | SEC-01, SEC-03, SEC-04, FUN-03 |
| 3 | Сервіс-власник даних | Валідація DTO (`extra="forbid"`) → перевірка власності об'єкта → бізнес-логіка з параметризованими запитами → запис журналу аудиту | 400, 422, 404 | SEC-06, FUN-04, SEC-10 |

### 2.4.2. Автентифікація та зберігання паролів

Паролі хешуються алгоритмом Argon2id з параметрами m ≥ 19 MiB, t ≥ 2, p = 1 (SEC-02). Хеш зберігається в `users.password_hash` у форматі PHC, який містить параметри й унікальну сіль; відкритий пароль не зберігається й не журналюється. Параметри хешу можна підвищувати без міграції: при успішному вході Auth Service перевіряє, чи відповідає збережений хеш поточним параметрам, і за потреби перехешовує пароль. Реалізація — бібліотека `argon2-cffi` (рішення автора, у SRS бібліотеку не зафіксовано).

На невдалий вхід система повертає однакову відповідь 401 для неіснуючого облікового запису і хибного пароля (FUN-02). Щоб час відповіді не розкривав існування облікового запису, для неіснуючого користувача Auth Service виконує перевірку проти фіктивного хешу з тими самими параметрами (рішення автора, не зафіксоване в SRS).

Захист від підбору паролів: не більше 5 невдалих спроб за 15 хв на пару (обліковий запис, IP) і не більше 20 за годину на обліковий запис, із прогресивною затримкою і без блокування облікового запису, щоб атакуючий не міг заблокувати чужий акаунт (SEC-05). Лічильники зберігаються в Redis (брокер) або PostgreSQL; якщо сховище лічильників недоступне, вхід відхиляється (fail-closed).

### 2.4.3. Сесії, токени та CSRF

| Елемент | Параметри |
| --- | --- |
| Access-токен | JWT, підпис ES256 (allowlist; `none` і HS* відхиляються), строк дії 15 хв, заголовок `kid`, claims `iss`, `aud`, `sub`, `role`, `venue_id` (для `staff`), `jti`, `iat`, `exp`. Ключі підпису ротуються не рідше ніж раз на 90 діб (SEC-01) |
| Передавання access-токена | Cookie `__Host-access` з атрибутами `HttpOnly; Secure; SameSite=Strict`, без `Domain`, `Path=/`; токен недоступний скриптам SPA (SEC-04) |
| Refresh-токен | Одноразовий, абсолютний строк 7 діб; у БД зберігається лише SHA-256 хеш (`refresh_tokens.token_hash`, 32 байти, `UNIQUE`); cookie з `Path=/v1/auth/refresh` |
| Ротація | Кожне оновлення видає новий refresh-токен, використаний стає недійсним. Повторне використання використаного токена відкликає всю родину (`family_id`) (FUN-24). Паралельне оновлення з двох вкладок обробляється grace-вікном до 10 с без відкликання родини |
| Вихід | `logout` відкликає родину refresh-токенів (FUN-25) |
| CSRF | Double-submit: заголовок `X-CSRF-Token` для всіх змінювальних методів плюс перевірка `Origin` або `Sec-Fetch-Site`. `SameSite=Strict` і єдиний origin для SPA та API роблять CORS непотрібним (SEC-04) |

Прив'язка Telegram виконується одноразовим токеном deep-link; у БД зберігається лише його хеш (`telegram_links.link_token_hash`, `UNIQUE`) і явна згода на сповіщення (FUN-41).

### 2.4.4. Авторизація: Guards, RBAC і перевірка власності

Авторизація має два незалежні шари з різними відповідями, щоб відмова не розкривала існування чужих об'єктів.

1. **RBAC-Guard в API Gateway.** Залежність FastAPI перед кожним маршрутом звіряє `role` з матрицею «роль × маршрут» (Додаток A SRS). Невідповідність дає 403 (FUN-03).
2. **Перевірка власності (ABAC) у сервісах-власниках.** Кожен ідентифікатор у шляху, query або тілі запиту перевіряється на належність користувачу; для чужого й неіснуючого об'єкта відповідь однакова — 404 (FUN-04). Це закриває BOLA/IDOR, зокрема для `trip_request_id` у тілі `POST /v1/trips`.
3. **Фільтр за власником у базовому класі репозиторію** (DC-10). Умова `owner_id` не пишеться в кожному запиті окремо, тому розробник не може її забути.
4. **Роль `staff` перевіряється за БД.** Відповідність співробітника закладу береться з таблиці `staff_members.venue_id`, а не з claims токена (FUN-19). Зміна закладу набуває чинності негайно, а не після спливу 15-хвилинного токена.
5. **Клієнт не може задавати `role` і `venue_id`**, окрім сценарію FUN-23, коли `owner` створює обліковий запис `staff`. Самореєстрація з роллю `staff` заборонена (FUN-01).

### 2.4.5. Валідація вводу, Mass Assignment та ін'єкції

- **DTO.** Схеми вводу Pydantic v2 мають `extra="forbid"` і відокремлені від схем виводу (SEC-06). Невідоме поле, наприклад `role` у тілі запиту, відхиляється, тому масове присвоєння неможливе. У контракті цьому відповідає `additionalProperties: false`. Схеми виводу не містять `password_hash` і службових полів.
- **SQL-ін'єкції.** Усі запити виконуються через SQLAlchemy з прив'язаними параметрами; рядки запитів не конкатенуються зі значеннями користувача. Статичний аналіз ruff із набором правил `S` (bandit) входить до CI (MNT-01).
- **Зовнішні відповіді.** Відповіді Gemini API і Mapbox валідуються за схемою (координати в допустимих межах, відсутність `null` у матриці); невалідна відповідь обробляється як відмова залежності (SEC-08, FUN-06).
- **Текст запиту та LLM.** Вільний текст не виконується й не інтерпретується як команда: він лише перетворюється на структурований `TripRequest` із перевіркою типів і діапазонів. Перед відправкою до Gemini API проходить редакція PII (email, телефон, номер картки, IBAN, URL з ідентифікаторами; recall ≥ 0,95 на синтетичному наборі), а `start_point`, `user_id`, email і `chat_id` не передаються (PRIV-01, PRIV-02). Якість розпізнавання імен вимірюється і документується як обмеження (TBD-11).
- **SSRF.** Сервіс виконує вихідні запити лише до заздалегідь відомих вузлів (Gemini API, Mapbox API, Telegram Bot API); URL, заданих користувачем, система не завантажує.

### 2.4.6. Rate limiting і квоти

Обмеження частоти реалізує алгоритм sliding window в Redis (кеш): 100 запитів/хв на користувача (на IP для неавтентифікованих) і 10 запитів/хв на користувача для операцій з викликом LLM; перевищення дає 429 із `Retry-After`. Заголовку `X-Forwarded-For` довіряють лише від Reverse Proxy. Redis недоступний: LLM-операції відхиляються (fail-closed), решта обслуговується (fail-open) з метрикою `ratelimit_degraded_total` (SEC-03). Окремо діють квоти ресурсів: не більше 2 активних задач оптимізації і 20 майбутніх бронювань на користувача (SEC-07), довжина черги `optimization` не більше 100 (REL-06). Повний розбір лімітів подано в підрозділі 2.5.

### 2.4.7. Audit Logging

Журнал аудиту (SEC-10) фіксує зміни ролей, ресурсів, слотів і статусів бронювань. Запис містить `user_id`, дію, сутність, ідентифікатор сутності, час у UTC і `correlation_id`. У БД це таблиця `audit_log` (`id bigint IDENTITY`, `user_id uuid` без зовнішнього ключа, `action varchar(64)`, `entity varchar(64)`, `entity_id`, `correlation_id`, `created_at`); записи створює тригер, журнал append-only, індекси: BRIN за `created_at` і B-tree за `(entity, entity_id)`. Відсутність зовнішнього ключа дозволяє записам пережити видалення користувача.

Поза SRS версії 0.2 автор додає журнал подій безпеки: відмови автентифікації, повторне використання refresh-токена (відкликання родини), відповіді 403, 404 при порушенні власності та 429 записуються структурованим JSON-журналом рівня WARNING із `user_id` (якщо відомий) і `correlation_id`, що дозволяє виявляти аномалії (наприклад, перебір ідентифікаторів). Журнали застосунку містять із ідентифікаторів користувача лише `user_id` і `correlation_id`, строк зберігання — 30 діб (PRIV-03).

### 2.4.8. Середовище та ланцюг постачання

- Контейнери розділено на мережі Docker `frontend`, `backend`, `data`; порти PostgreSQL і Redis на хості не публікуються (SEC-09).
- Секрети зберігаються в Docker secrets і відсутні в репозиторії та образах (SEC-02). Приватний ключ підпису JWT також передається як секрет.
- Образи не повинні містити вразливостей CRITICAL і HIGH із доступним виправленням (SEC-02). Залежності фіксуються lock-файлами, Dependabot перевіряє pip, npm, Docker і GitHub Actions (MNT-03).
- CI виконує ruff (набори E, F, I, B, S), mypy (strict для доменних модулів), pytest; Quality Gate SonarQube є обов'язковою умовою злиття (MNT-01).
- Видалення облікового запису і персональних даних завершується за 30 діб (PRIV-04, Додаток B).

### 2.4.9. Трасування до OWASP Top 10:2025

| Категорія | Механізми Roame | Підрозділ |
| --- | --- | --- |
| A01 Broken Access Control (включно з SSRF) | RBAC-Guard (403), перевірка власності (404), фільтр у базовому репозиторії, `staff` за БД, фіксований перелік вихідних вузлів | 2.4.4, 2.4.5 |
| A02 Security Misconfiguration | Мережі Docker, неопубліковані порти БД і Redis, Docker secrets, заголовки безпеки, HSTS | 2.4.1, 2.4.8 |
| A03 Software Supply Chain Failures | Lock-файли, Dependabot, сканування образів, SonarQube Quality Gate | 2.4.8 |
| A04 Cryptographic Failures | TLS 1.3, ES256, Argon2id, SHA-256 для refresh-токенів, ротація ключів раз на 90 діб | 2.4.2, 2.4.3 |
| A05 Injection | Параметризовані запити, DTO з `extra="forbid"`, ruff `S`, валідація відповідей LLM | 2.4.5 |
| A06 Insecure Design | Одна транзакція бронювання, ідемпотентність, квоти 2 і 20, ліміт черги 100 | 2.4.6, підрозділ 2.1 |
| A07 Authentication Failures | Одноразовий refresh-токен із виявленням повторного використання, ліміти спроб входу, однакова відповідь 401 | 2.4.2, 2.4.3 |
| A08 Software or Data Integrity Failures | Allowlist алгоритмів JWT, Transactional Outbox, ідемпотентні споживачі, валідація відповідей зовнішніх API | 2.4.3, 2.4.5 |
| A09 Security Logging & Alerting Failures | `audit_log`, JSON-журнали з `correlation_id`, журнал подій безпеки, метрики `/metrics` | 2.4.7 |
| A10 Mishandling of Exceptional Conditions | Fail-closed для LLM-лімітів і лічильників входу, fail-open для решти, відкат транзакцій, помилки RFC 9457, dead-letter черга | 2.4.2, 2.4.6 |

### 2.4.10. Прийняті ризики та відкриті питання

| № | Питання | Стан |
| --- | --- | --- |
| OQ-1 | Access-токен не відкликається до спливу строку (до 15 хв), зокрема після `logout` і зміни ролі. Для `staff` ризик зменшує перевірка за БД | Прийнятий ризик |
| OQ-2 | Механізм передавання особи користувача від API Gateway до сервісів не визначений: сервіси перевіряють власність, але не описано, чи перевіряють вони JWT самостійно | Відкрите питання |
| OQ-3 | Трафік Reverse Proxy → API Gateway → сервіси йде по HTTP у мережі `backend` без TLS; захист забезпечує сегментація мереж Docker | Прийнятий ризик |
| OQ-4 | Argon2id (19 MiB і CPU на кожну перевірку) може бути підсилювачем DoS на вузлі 4 vCPU; обмеження одночасних хешувань у Auth Service пропонується, але не специфіковане | Відкрите питання |
| OQ-5 | Правила сповіщення про інциденти (alerting) не визначені; є лише збір метрик | Відкрите питання |
| OQ-6 | Відповідність `audit_log` (записи переживають видалення користувача) вимозі PRIV-04 щодо видалення персональних даних потребує рішення | Відкрите питання |
| OQ-7 | Процедура ротації ключів ES256 (хто зберігає, як публікується `kid`) не описана | Відкрите питання |

## 2.5. Специфікація міжсервісних контрактів (API) та топологія маршрутів

Обраний формат контракту: OpenAPI 3.1 (YAML), що відповідає MNT-02 і є надмножиною OpenAPI 3.0. Контракт описує критичний бізнес-сценарій «запит → оптимізація → підтвердження маршруту → бронювання» на межі контейнерів React SPA → Reverse Proxy → API Gateway та сервісів-власників (C4 рівень 2, зв'язки C2а-05, C2а-06, C2а-09, C2а-10). Деталізовану специфікацію маршрутів зафіксовано у файлі [openapi.yaml](./api/openapi.yaml) (8 операцій).

Схема безпеки: `accessCookie` — JWT ES256 у cookie `__Host-access` (SEC-01, SEC-04); `csrfHeader` — `X-CSRF-Token` для змінювальних методів. Помилки подаються в RFC 9457 `application/problem+json` з машинним полем `code`. Усі схеми вводу мають `additionalProperties: false` (еквівалент `extra="forbid"`, SEC-06). Контракт Auth Service (`/v1/auth/*`) винесено в Розділ 3.

### 2.5.1. Карта інтерфейсних маршрутів системи

| ID | Метод | URI | Вхідні параметри / Payload | Призначення і контейнер-обробник |
| --- | --- | --- | --- | --- |
| API-REQ-01 | POST | `/v1/trip-requests` | Тіло `TripRequestCreate`: обов'язкове `start_point` (lat, lon); рівно одне з `text` (3–1000 символів) або `structured`; необов'язкові `language` (uk, en), `radius_km` (більше 0 і не більше 50, типово 10), `travel_profile` (WALKING, DRIVING). Заголовок `X-Correlation-Id` необов'язковий | `createTripRequest`. Перетворює природномовний запит на структурований `TripRequest` і відбирає до 50 кандидатів. Контейнер-обробник: Recommendation Service (C2а-09) |
| API-REQ-02 | POST | `/v1/trips` | Заголовок `Idempotency-Key` (UUID v4, обов'язковий). Тіло `TripCreate`: `trip_request_id` (UUID) | `createOptimizationJob`. Створює задачу оптимізації зі статусом `PENDING` і ставить її в чергу `optimization`. Контейнер-обробник: Recommendation Service (C2а-09) |
| API-REQ-03 | GET | `/v1/jobs/{job_id}` | Параметр шляху `job_id` (UUID) | `getOptimizationJob`. Повертає статус задачі, `itinerary_id` при `SUCCESS` або перелік конфліктних обмежень при `INFEASIBLE`. Контейнер-обробник: Recommendation Service (C2а-09) |
| API-REQ-04 | GET | `/v1/itineraries/{itinerary_id}` | Параметр шляху `itinerary_id` (UUID) | `getItinerary`. Повертає маршрут (до 50 зупинок) для відображення на карті. Контейнер-обробник: Booking Service (C2а-10) |
| API-REQ-05 | PUT | `/v1/itineraries/{itinerary_id}/confirmation` | Параметр шляху `itinerary_id` (UUID); заголовок `Idempotency-Key` (UUID v4, обов'язковий). Тіло `ConfirmationRequest`: `accept_terms` = `true` | `confirmItinerary`. Підтверджує маршрут і резервує всі слоти однією транзакцією за принципом «все або нічого». Контейнер-обробник: Booking Service (C2а-10) |
| API-REQ-06 | GET | `/v1/bookings` | Query: `status` (CONFIRMED, COMPLETED, CANCELLED), `limit` (1–100, типово 20), `cursor` (непрозорий рядок, до 256 символів) | `listBookings`. Повертає сторінку власних бронювань з keyset-пагінацією. Контейнер-обробник: Booking Service (C2а-10) |
| API-REQ-07 | PUT | `/v1/bookings/{booking_id}/cancellation` | Параметр шляху `booking_id` (UUID); тіла немає | `cancelBooking`. Скасовує бронювання до початку слота; повторне скасування повертає той самий результат. Контейнер-обробник: Booking Service (C2а-10) |
| API-REQ-08 | PUT | `/v1/bookings/{booking_id}/completion` | Параметр шляху `booking_id` (UUID); тіла немає | `completeBooking`. Підтверджує візит гостя персоналом закладу. Контейнер-обробник: Booking Service (C2а-10) |

Усі шляхи подано відносно базового URL `https://localhost/v1` зі стенда Docker Compose (у таблиці вказано повний префікс `/v1`). Запит проходить ланцюг React SPA → Reverse Proxy (C2а-05) → API Gateway (C2а-06) → сервіс-власник. Операції Auth Service (`/v1/auth/*`), закладів, персоналу, відгуків, прив'язки Telegram та профілю не входять до `openapi.yaml`; їхній контракт наведено в Розділі 3.

### 2.5.2. Права доступу, ідемпотентність і коди відповідей

| ID | Роль | CSRF-токен | Idempotency-Key | Успішна відповідь | Коди помилок |
| --- | --- | --- | --- | --- | --- |
| API-REQ-01 | traveler | так | ні | 201, заголовок `Location` | 400, 401, 403, 422, 429, 502, 503 |
| API-REQ-02 | traveler | так | так | 202, заголовки `Location`, `Retry-After` | 400, 401, 403, 404, 409, 422, 429, 503 |
| API-REQ-03 | traveler | ні | ні | 200; для `PENDING` і `RUNNING` додається `Retry-After` | 400, 401, 403, 404, 429 |
| API-REQ-04 | traveler | ні | ні | 200 | 400, 401, 403, 404, 429 |
| API-REQ-05 | traveler | так | так | 201; 200 при повторі з тим самим ключем і тілом | 400, 401, 403, 404, 409, 410, 422, 429, 503 |
| API-REQ-06 | traveler | ні | ні | 200 | 400, 401, 403, 429 |
| API-REQ-07 | traveler | так | ні | 200 | 400, 401, 403, 404, 409, 429 |
| API-REQ-08 | staff | так | ні | 200 | 400, 401, 403, 404, 409, 429 |

Усі помилки повертаються у форматі RFC 9457 (`application/problem+json`) з машинним полем `code`. Автентифікація — JWT ES256 у cookie `__Host-access`; CSRF-токен передається заголовком `X-CSRF-Token` лише для змінювальних методів (POST, PUT).

Ролі для API-REQ-02, 03, 05, 06, 07 і 08 взято з Додатка A до SRS. Для API-REQ-01 і 04 рядків у Додатку A версії 0.2 немає; роль `traveler` випливає з вимог FUN-05 і FUN-38 (власник маршруту) та буде внесена до Додатка A у версії 0.3.

### 2.5.3. Наскрізні обмеження

| Обмеження | Значення | Де застосовується | Відповідь при порушенні | Джерело |
| --- | --- | --- | --- | --- |
| Max Body Size | Тіло запиту не більше 64 КБ; у схемах додатково `text` ≤ 1000 символів, `stops` ≤ 50, `cursor` ≤ 256 символів | Reverse Proxy (до передачі в API Gateway); далі валідація схем Pydantic з `extra="forbid"` | 413 від Reverse Proxy (код не входить до `openapi.yaml`, бо запит не доходить до застосунку); 422 `VALIDATION_ERROR` | PERF-03, SEC-06 |
| Пагінація | Keyset; `limit` від 1 до 100 (типово 20); `next_cursor` дорівнює `null` на останній сторінці | Booking Service, `GET /v1/bookings` | 400 при некоректних `limit`, `cursor`, `status` | FUN-42 |
| CORS | Не вмикається: SPA і API обслуговуються з одного origin через Reverse Proxy, заголовки `Access-Control-*` не видаються. Міжсайтові запити блокують `SameSite=Strict`, перевірка `Origin` або `Sec-Fetch-Site` і `X-CSRF-Token` | Reverse Proxy, API Gateway | 403 при невдалій перевірці | SEC-04 |
| Rate limiting | Sliding window у Redis (кеш): 100 запитів/хв на користувача (на IP для неавтентифікованих); 10 запитів/хв на користувача для операцій з викликом LLM (API-REQ-01). Квоти: не більше 2 активних задач і 20 майбутніх бронювань; довжина черги `optimization` не більше 100 | API Gateway (частота); Recommendation Service і Booking Service (квоти) | 429 з `Retry-After`; 503 `QUEUE_FULL`. Redis недоступний: LLM-операції відхиляються (503 `RATE_LIMIT_UNAVAILABLE`, fail-closed), решта обслуговується (fail-open) з метрикою `ratelimit_degraded_total` | SEC-03, SEC-07, REL-06 |
| IDOR (BOLA) | Кожен ідентифікатор об'єкта у шляху, query або тілі перевіряється на належність користувачу; чужий і неіснуючий об'єкт неможливо розрізнити | Сервіси-власники даних (Recommendation Service, Booking Service) | 404 | FUN-04, FUN-19 |

Значення 64 КБ узято з умов вимірювання PERF-03. Як обов'язкове обмеження на Reverse Proxy воно в SRS версії 0.2 не зафіксоване і потребує окремої вимоги у версії 0.3. Перевірка ролі за матрицею (403) виконується в API Gateway, а перевірка власності (404) — у сервісах-власниках, бо дані про власника зберігаються лише там.

### 2.5.4. Data Flows

#### DF-01. Побудова запиту та постановка задачі оптимізації (API-REQ-01, 02, 03)

1. React SPA надсилає `POST /v1/trip-requests` на Reverse Proxy (C2а-05) через TLS 1.3. Reverse Proxy відхиляє тіло понад 64 КБ відповіддю 413, решту запитів передає API Gateway (C2а-06).
2. API Gateway перевіряє підпис і строк дії access-токена в cookie `__Host-access` (401), `Origin` або `Sec-Fetch-Site` та `X-CSRF-Token` (403), роль `traveler` (403) і ліміт 10 запитів/хв для LLM-операцій (429). Лічильники зберігаються в Redis (кеш) (C2а-07). Запит передається Recommendation Service (C2а-09).
3. Recommendation Service валідує тіло за схемою з `extra="forbid"`: некоректний JSON дає 400, порушення схеми або бракуючі поля — 422 (`VALIDATION_ERROR`, `MISSING_FIELDS`).
4. Текст проходить PII-редакцію; `start_point` до Gemini API не передається. Gemini API (C2б-03) повертає `TripRequest`; невалідна відповідь після двох повторів дає 502 `LLM_INVALID_RESPONSE`. Якщо передано `structured`, виклик LLM не виконується.
5. ANN-пошук у PostgreSQL (C2а-13) відбирає до 50 кандидатів; за їх відсутності повертається 422 `NO_CANDIDATES`. Знімок кандидатів зберігається, клієнт отримує 201 із заголовком `Location`.
6. Клієнт надсилає `POST /v1/trips` із `Idempotency-Key` і `trip_request_id`. Після перевірок з кроків 1 і 2 (для цієї операції діє загальний ліміт 100 запитів/хв) Recommendation Service перевіряє, що `trip_request_id` належить користувачу (інакше 404), що активних задач не більше двох (інакше 429) і що черга `optimization` не довша за 100 (інакше 503 `QUEUE_FULL`). Повторний запит з тим самим ключем і тілом повертає ту саму задачу; з тим самим ключем, але іншим тілом — 422 `IDEMPOTENCY_KEY_REUSED`.
7. Створюється запис `optimization_jobs` зі статусом `PENDING`, `job_id` публікується в брокер (C2б-04). Якщо брокер недоступний, повертається 503 `BROKER_UNAVAILABLE` і запис не створюється. Успішна відповідь — 202 із заголовками `Location: /v1/jobs/{job_id}` і `Retry-After`.
8. Клієнт опитує `GET /v1/jobs/{job_id}` з інтервалом `Retry-After`. Чужа задача дає 404. При `SUCCESS` відповідь містить `itinerary_id`, при `INFEASIBLE` — перелік `conflicts`.

#### DF-02. Підтвердження маршруту (API-REQ-04, 05)

1. Клієнт отримує маршрут запитом `GET /v1/itineraries/{itinerary_id}`; Booking Service повертає його лише власнику (інакше 404).
2. Клієнт надсилає `PUT /v1/itineraries/{itinerary_id}/confirmation` з `Idempotency-Key` і тілом `accept_terms = true`. Reverse Proxy і API Gateway виконують ті самі перевірки, що в DF-01 (розмір тіла, токен, CSRF, роль, 100 запитів/хв).
3. Booking Service (C2а-10) обчислює SHA-256 тіла й шукає запис ключа за трійкою (користувач, операція, ключ). Інше тіло дає 422 `IDEMPOTENCY_KEY_REUSED`; паралельний дублікат у статусі `IN_PROGRESS` — 409 `IDEMPOTENCY_IN_PROGRESS`; завершений запис — збережену відповідь зі статусом 200.
4. У транзакції PostgreSQL (C2а-14) маршрут вибирається `FOR UPDATE` за умовою `user_id` = поточний користувач; чужий або неіснуючий маршрут дає 404. Уже підтверджений маршрут дає 409 `ALREADY_CONFIRMED`, маршрут із простроченим `valid_until` — 410, задача не в статусі `SUCCESS` — 409 `INVALID_STATE`, перевищення ліміту 20 майбутніх бронювань — 429.
5. Слоти оновлюються в порядку зростання `slot_id` (це виключає взаємне блокування) умовою `booked + party_size <= capacity`. Якщо хоча б для одного слота місткості бракує, транзакція відкочується, жодне бронювання не створюється, клієнт отримує 409 `SLOT_CONFLICT` з переліком `conflicting_slot_ids`.
6. Інакше для кожного слота створюється бронювання `CONFIRMED` і подія `BOOKING_CONFIRMED` у таблиці `outbox` в тій самій транзакції, ключ ідемпотентності переходить у `COMPLETED`, виконується COMMIT; відповідь — 201 з `Confirmation`. При тимчасових помилках PostgreSQL (SQLSTATE 40001, 40P01, 55P03) виконується до трьох повторних спроб із випадковою затримкою, після чого повертається 503.

#### DF-03. Перелік бронювань з пагінацією (API-REQ-06)

1. Клієнт надсилає `GET /v1/bookings` з необов'язковими `status`, `limit` і `cursor`. CSRF-токен для GET не потрібен; решта перевірок API Gateway збігається з DF-01.
2. Booking Service будує вибірку лише за `user_id` з access-токена (`WHERE user_id = :sub`). Значення, закодовані в курсорі, ніколи не визначають, чиї бронювання читаються: підмінений курсор не відкриває чужих даних.
3. Порядок сторінок — `created_at DESC, id`; його підтримує індекс `(user_id, created_at DESC, id)`. Курсор кодує позицію останнього елемента попередньої сторінки.
4. Відповідь містить не більше `limit` елементів (типово 20, максимум 100). Для останньої сторінки `next_cursor` дорівнює `null`.
5. Значення `limit` поза діапазоном 1–100, непрозорий курсор довший за 256 символів або такий, що не розпізнається, чи невідомий `status` дають 400.

#### DF-04. Скасування бронювання та підтвердження візиту (API-REQ-07, 08)

1. `PUT /v1/bookings/{booking_id}/cancellation`: після перевірок API Gateway Booking Service перевіряє, що бронювання належить користувачу (інакше 404). Скасування дозволене до `slot.start`; бронювання у статусі `COMPLETED` дає 409; уже скасоване бронювання повертається зі статусом 200 без змін. Зміна статусу на `CANCELLED` і звільнення місткості слота виконуються в одній транзакції.
2. `PUT /v1/bookings/{booking_id}/completion`: операція доступна лише ролі `staff` (інакше 403). Booking Service порівнює `venue_id` персоналу із закладом бронювання за даними БД, а не за claims токена; незбіг дає 404. Недопустимий перехід стану дає 409. Успішний результат — статус `COMPLETED`, подія записується в `outbox` тієї самої транзакції.

## 2.6. Моделювання користувацького досвіду та транзакційних сценаріїв

### 2.6.1. Діаграма Use Case

*Рисунок 2.6. Діаграма Use Case системи Roame (StarUML). Місце для зображення: межі системи Roame; первинні актори — Мандрівник, Власник закладу, Персонал закладу; вторинні актори — Gemini API, Mapbox API, Telegram Bot API; узагальнення Користувач → Мандрівник, Власник, Персонал.*

### 2.6.2. Огляд специфікацій

Специфікації охоплюють три транзакційні сценарії, що проходять через усі ключові контейнери: побудову розкладу (UC-01), атомарне бронювання (UC-02) і підтвердження візиту персоналом (UC-03). Кожен сценарій подано за схемою: передумови (Preconditions), основний сценарій (Happy Path), альтернативні сценарії (Alternative Flows), виняткові ситуації (Exception Flows), постумови (Postconditions). Сценарії пов'язані послідовно: результат UC-01 є передумовою UC-02, а результат UC-02 — передумовою UC-03.

| Use Case | Первинний актор | Вторинні актори | Операції контракту | Вимоги SRS |
| --- | --- | --- | --- | --- |
| UC-01 | Мандрівник | Gemini API, Mapbox API | API-REQ-01, 02, 03, 04 | FUN-05, 06, 08–12, 30, 32–35; PRIV-01; SEC-07 |
| UC-02 | Мандрівник | — (сповіщення надсилає Telegram Bot API асинхронно) | API-REQ-04, 05 | FUN-04, 17, 36, 38, 40; REL-01 |
| UC-03 | Персонал закладу | Telegram Bot API | API-REQ-08 | FUN-19, 21, 39, 40, 43; REL-07 |

### 2.6.3. Специфікації Use Case

#### UC-01. Сформувати запит і побудувати розклад

| Поле | Значення |
| --- | --- |
| Первинний актор | Мандрівник (`traveler`) |
| Вторинні актори | Gemini API (структурування запиту, embedding), Mapbox API (матриця часу переміщення) |
| Тригер | Мандрівник вводить опис подорожі та точку старту в React SPA |
| Контейнери | React SPA, Reverse Proxy, API Gateway, Recommendation Service, Optimization Worker, Geo Service, PostgreSQL, Redis (брокер, кеш) |

**Передумови (Preconditions)**

1. Мандрівник автентифікований: у cookie `__Host-access` є дійсний access-токен із роллю `traveler`.
2. У БД є заклади з обчисленими векторами `vector(768)`.
3. У мандрівника менше двох активних задач оптимізації (SEC-07).
4. Черга `optimization` містить менше 100 задач, брокер доступний.

**Основний сценарій (Happy Path)**

1. Мандрівник вводить запит природною мовою (`uk` або `en`, до 1000 символів) і вказує точку старту на карті.
2. SPA надсилає `POST /v1/trip-requests`.
3. API Gateway перевіряє токен, CSRF-токен, роль і ліміт 10 запитів/хв для LLM-операцій.
4. Recommendation Service редагує PII у тексті та передає його до Gemini API без `start_point`.
5. Gemini API повертає структурований `TripRequest`; система перевіряє його за схемою (дати, бюджет, категорії, темп, кількість осіб).
6. Система обчислює embedding запиту і відбирає з PostgreSQL до 50 кандидатів за радіусом, категоріями та графіком роботи.
7. Система зберігає знімок кандидатів і повертає 201 із `TripRequest`.
8. Мандрівник перевіряє параметри та підтверджує побудову; SPA надсилає `POST /v1/trips` із новим `Idempotency-Key`.
9. Система створює задачу зі статусом `PENDING`, публікує `job_id` у чергу `optimization` і повертає 202 із заголовками `Location` та `Retry-After`.
10. Optimization Worker переводить задачу в `RUNNING`, отримує від Geo Service матрицю часу переміщення (Mapbox Matrix) і розв'язує задачу TOPTW у дві фази.
11. Worker в одній транзакції записує маршрут, статус `SUCCESS` і подію `OPTIMIZATION_FINISHED` у таблицю `outbox`.
12. SPA опитує `GET /v1/jobs/{job_id}` з інтервалом `Retry-After`; отримавши `SUCCESS` та `itinerary_id`, запитує `GET /v1/itineraries/{itinerary_id}` і показує маршрут на карті.

**Альтернативні сценарії (Alternative Flows)**

- **A1 (крок 2).** Мандрівник передає поле `structured` замість `text`. Виклик Gemini API для структурування пропускається, кроки 4 і 5 не виконуються, сценарій продовжується з кроку 6.
- **A2 (крок 6).** Gemini API недоступний для embedding. Система виконує повнотекстовий пошук PostgreSQL, повертає `candidates_degraded = true`; сценарій продовжується з кроку 7.
- **A3 (крок 10).** Mapbox Matrix недоступний. Worker оцінює час переміщення за формулою Гаверсина і позначає задачу `degraded = true`; сценарій продовжується.
- **A4 (крок 10).** Mapbox повернув `null` для дуги матриці. Дуга виключається з моделі, а точка, недосяжна за всіма дугами, виключається з розкладу (FUN-34).
- **A5 (крок 8).** Клієнт повторює `POST /v1/trips` із тим самим `Idempotency-Key` і тілом. Система повертає ту саму задачу, нового запису не створює.
- **A6 (крок 12).** Задача перебуває в `PENDING` або `RUNNING`. SPA повторює опитування через `Retry-After`.

**Виняткові ситуації (Exception Flows)**

- **E1 (крок 3).** Токен відсутній або недійсний: 401. Не пройдено перевірку CSRF або роль не `traveler`: 403. SPA відправляє користувача на сторінку входу, стан системи не змінюється.
- **E2 (кроки 3, 9).** Перевищено ліміт частоти або кількість активних задач: 429 із `Retry-After`. Redis недоступний для LLM-операції: 503 `RATE_LIMIT_UNAVAILABLE` (fail-closed).
- **E3 (крок 5).** Відсутні обов'язкові поля: 422 `MISSING_FIELDS` з переліком полів. Мандрівник доповнює запит або передає `structured`.
- **E4 (крок 5).** Gemini API двічі повернув відповідь, що не відповідає схемі: 502 `LLM_INVALID_RESPONSE`. Дані не зберігаються; мандрівник може скористатися сценарієм A1.
- **E5 (крок 6).** Жоден заклад не відповідає фільтрам: 422 `NO_CANDIDATES`. Мандрівник збільшує радіус або змінює категорії.
- **E6 (крок 9).** `trip_request_id` належить іншому користувачу або не існує: 404. Брокер недоступний: 503 `BROKER_UNAVAILABLE`, запис задачі не створюється. Черга переповнена: 503 `QUEUE_FULL` із `Retry-After`. Той самий ключ з іншим тілом: 422 `IDEMPOTENCY_KEY_REUSED`.
- **E7 (кроки 10–11).** CP-SAT доводить недосяжність: задача отримує `INFEASIBLE`, відповідь містить перелік `conflicts`; мандрівник послаблює обмеження (бюджет, дати, темп) і повторює сценарій. Ліміт часу без допустимого розв'язку: `TIMEOUT`. Виняток або вичерпання трьох повторів: `FAILED` із `error_code`, задача потрапляє в dead-letter чергу.
- **E8 (крок 10).** Worker аварійно завершився під час виконання. Брокер повторно доставляє задачу (семантика at-least-once), статус повертається до `PENDING`; ідемпотентність за `job_id` гарантує єдиний запис результату. Задачу в `PENDING` або `RUNNING`, старшу за `time_limit` + 120 с, фоновий процес переводить у `FAILED`.

**Постумови (Postconditions)**

- *Успіх.* Існують `TripRequest` зі знімком кандидатів і задача у статусі `SUCCESS`; збережено маршрут із `valid_until`; подію `OPTIMIZATION_FINISHED` записано в `outbox` у тій самій транзакції, що й результат. Бронювань не створено, лічильники слотів не змінено.
- *Відмова.* Маршрут не створено; задача залишається в одному з термінальних статусів (`INFEASIBLE`, `TIMEOUT`, `FAILED`) або не створюється зовсім; бронювань і змін місткості немає; персональні дані з тексту запиту до Gemini API не передано.

#### UC-02. Підтвердити маршрут і забронювати слоти

| Поле | Значення |
| --- | --- |
| Первинний актор | Мандрівник (`traveler`) |
| Вторинні актори | Немає. Сповіщення в Telegram формується асинхронно через `outbox` і не входить до транзакції |
| Тригер | Мандрівник приймає умови та натискає «Підтвердити маршрут» |
| Контейнери | React SPA, Reverse Proxy, API Gateway, Booking Service, PostgreSQL |

**Передумови (Preconditions)**

1. Мандрівник автентифікований (роль `traveler`).
2. Задача оптимізації мандрівника завершена зі статусом `SUCCESS` (результат UC-01); маршрут належить мандрівнику, ще не підтверджений, `valid_until` не минув.
3. У мандрівника менше 20 майбутніх бронювань (SEC-07).
4. Клієнт згенерував `Idempotency-Key` (UUID v4).

**Основний сценарій (Happy Path)**

1. Мандрівник переглядає маршрут на карті, приймає умови (`accept_terms = true`) і підтверджує його.
2. SPA надсилає `PUT /v1/itineraries/{itinerary_id}/confirmation` із `Idempotency-Key` і `X-CSRF-Token`.
3. API Gateway перевіряє токен, CSRF-токен, роль і ліміт 100 запитів/хв.
4. Booking Service обчислює SHA-256 тіла, не знаходить запису про ключ і фіксує його зі станом `IN_PROGRESS` окремою транзакцією.
5. Система відкриває транзакцію PostgreSQL і блокує маршрут (`FOR UPDATE`) за ідентифікатором і `user_id`; перевіряє, що маршрут не підтверджений, `valid_until` не минув, а задача має статус `SUCCESS`.
6. Система виділяє унікальні `slot_id` маршруту, сортує їх за зростанням і для кожного збільшує `booked` на `party_size` за умови `booked + party_size <= capacity`.
7. Усі слоти зарезервовано. Система створює бронювання `CONFIRMED` та події `BOOKING_CONFIRMED` в `outbox`, записує `confirmed_at`, переводить ключ у стан `COMPLETED` і фіксує транзакцію (COMMIT).
8. Система повертає 201 із `Confirmation`; SPA показує список бронювань.
9. Асинхронно Outbox Relay публікує події, а Notification Service надсилає мандрівнику сповіщення в Telegram, якщо акаунт прив'язано.

**Альтернативні сценарії (Alternative Flows)**

- **A1 (крок 4).** Запис про ключ існує у стані `COMPLETED`, хеш тіла збігається. Система повертає збережену відповідь зі статусом 200; змін у даних немає.
- **A2 (крок 6).** Частина зупинок маршруту не має слота (`slot_id = null`). Для них бронювання не створюються; решта зупинок резервується за основним сценарієм.
- **A3 (крок 7).** Виникла тимчасова помилка PostgreSQL (SQLSTATE 40001, 40P01, 55P03). Транзакція відкочується і повторюється з кроку 5 із затримкою та jitter, до трьох спроб; успішна спроба продовжує сценарій із кроку 7.

**Виняткові ситуації (Exception Flows)**

- **E1 (крок 3).** 401, 403 або 429 за тими самими правилами, що й у UC-01. Стан системи не змінюється.
- **E2 (крок 4).** Той самий `Idempotency-Key`, але інше тіло: 422 `IDEMPOTENCY_KEY_REUSED`. Паралельний дублікат у стані `IN_PROGRESS`: 409 `IDEMPOTENCY_IN_PROGRESS`.
- **E3 (крок 5).** Маршрут чужий або не існує: 404. Маршрут уже підтверджено: 409 `ALREADY_CONFIRMED`. Задача не у статусі `SUCCESS`: 409 `INVALID_STATE`. Минув `valid_until`: 410; мандрівник повертається до UC-01 для нової побудови.
- **E4 (крок 6).** Для будь-якого слота бракує місткості: транзакція повністю відкочується, відповідь — 409 `SLOT_CONFLICT` із `conflicting_slot_ids`. Жодне бронювання не створено, `booked` не змінено; мандрівник обирає інший маршрут.
- **E5 (крок 5).** Перевищено ліміт 20 майбутніх бронювань: 429.
- **E6 (крок 7).** Тимчасова помилка збереглася після трьох спроб: 503, дані не змінено; клієнт повторює запит із тим самим ключем.
- **E7 (після кроку 7).** Зв'язок обірвано після COMMIT, до отримання відповіді. Бронювання вже створено; повторний запит з тим самим ключем і тілом спрацьовує як A1 і не створює дублікатів.

**Постумови (Postconditions)**

- *Успіх.* Для кожного унікального слота маршруту існує бронювання `CONFIRMED`; для кожного слота `booked` не перевищує `capacity`; у маршруті заповнено `confirmed_at`; в `outbox` є подія `BOOKING_CONFIRMED` на кожне бронювання; результат збережено під ключем ідемпотентності на 24 год.
- *Відмова.* Бронювань немає, `booked` без змін, `confirmed_at` порожній, нових подій в `outbox` немає. Маршрут можна підтвердити повторно, окрім випадку 410.

#### UC-03. Підтвердити візит гостя

| Поле | Значення |
| --- | --- |
| Первинний актор | Персонал закладу (`staff`) |
| Вторинні актори | Telegram Bot API (доставка сповіщення мандрівнику) |
| Тригер | Гість прибув у заклад на заброньований слот |
| Контейнери | React SPA, Reverse Proxy, API Gateway, Booking Service, PostgreSQL, Outbox Relay, Notification Service, Redis (брокер) |

**Передумови (Preconditions)**

1. Персонал автентифікований; обліковий запис із роллю `staff` створив власник закладу (FUN-23) і прив'язав до `venue_id`.
2. Бронювання існує у статусі `CONFIRMED` і стосується закладу цього співробітника.
3. Поточний час не раніший за `slot.start`.

**Основний сценарій (Happy Path)**

1. Гість прибуває у заклад і пред'являє бронювання; співробітник відкриває його в інтерфейсі SPA.
2. SPA надсилає `PUT /v1/bookings/{booking_id}/completion` із `X-CSRF-Token`.
3. API Gateway перевіряє токен, CSRF-токен, роль `staff` і ліміт 100 запитів/хв.
4. Booking Service зчитує бронювання й порівнює `venue_id` співробітника із закладом бронювання за даними БД, а не за claims токена.
5. Система перевіряє, що статус — `CONFIRMED` і `slot.start` уже настав.
6. В одній транзакції статус змінюється на `COMPLETED`, записується `completed_at` і подія `BOOKING_COMPLETED` в `outbox`; виконується COMMIT.
7. Система повертає 200 із бронюванням у статусі `COMPLETED`.
8. Асинхронно Outbox Relay публікує подію в чергу `notifications`; Notification Service викликає Telegram Bot API, і мандрівник отримує сповіщення.

**Альтернативні сценарії (Alternative Flows)**

- **A1 (крок 8).** Акаунт Telegram не прив'язаний або згоду відкликано. Сповіщення не надсилається (FUN-43); статус бронювання від цього не залежить.
- **A2 (крок 8).** Telegram Bot API недоступний. Подія залишається в черзі повторних спроб, доставка відбувається пізніше за семантикою at-least-once з дедуплікацією за `event_id`; на роботу персоналу це не впливає.
- **A3 (крок 8).** Telegram відповів 403 «Forbidden by user». Акаунт позначається як відв'язаний, повторні спроби припиняються (REL-07).

**Виняткові ситуації (Exception Flows)**

- **E1 (крок 3).** Токен недійсний: 401. Не пройдено перевірку CSRF або роль не `staff`: 403.
- **E2 (крок 4).** Бронювання не існує або належить іншому закладу: 404, щоб не розкривати факт існування чужого бронювання (BOLA).
- **E3 (крок 5).** Статус не `CONFIRMED` (бронювання скасоване або вже підтверджене) або візит ще не розпочався: 409. Стан не змінюється.
- **E4 (крок 6).** Паралельний запит іншого співробітника. Перехід `CONFIRMED` → `COMPLETED` виконується лише один раз, тому другий запит отримує 409.
- **E5 (крок 6).** Мандрівник скасовує бронювання одночасно з підтвердженням візиту. Транзакції серіалізуються на рядку бронювання: переможе перша, друга отримає 409 через недопустимий перехід за Додатком C.
- **E6 (крок 6).** Помилка запису в БД. Транзакція відкочується, статус залишається `CONFIRMED`, події в `outbox` немає; повторний запит безпечний.

**Постумови (Postconditions)**

- *Успіх.* Бронювання у статусі `COMPLETED` із `completed_at`; подію `BOOKING_COMPLETED` записано в `outbox` у тій самій транзакції; скасувати таке бронювання вже неможливо.
- *Відмова.* Статус бронювання не змінився, подій в `outbox` не додано.

### 2.6.4. Алгоритми критичних вузлів системи та граничні випадки

Позначення: `:=` — присвоювання; `=` — порівняння; `AND`, `OR`, `NOT` — булеві оператори; `X[i]` — i-й елемент масиву; `|X|` — потужність множини; `∅` — порожня множина. Блоки: овал — термінатор, паралелограм — ввід/вивід, прямокутник — процес, ромб — рішення.

#### 2.6.4.1. Алгоритм 1. Інтерпретація наміру і відбір кандидатів (Recommendation Service, `POST /v1/trip-requests`)

Вхід: користувач `u`, текст `Text` або структурована форма `Structured`, точка старту, радіус `R`, профіль. Вихід: `TripRequest` і знімок кандидатів `C[1..N]`, N ≤ 50.

1. Якщо `(Text = null) AND (Structured = null)` → 422.
2. Якщо `Structured ≠ null`: `TR := Structured`, виклик LLM пропускається.
3. Інакше `T' := RedactPII(Text)`; `k := 0`; цикл: `Resp := Gemini.Parse(T')`; якщо `Resp.error ≠ null` (після політики REL-02) → 503 `LLM_UNAVAILABLE`; якщо `ValidSchema(Resp) = FALSE` → `k := k + 1`, при `k ≤ 2` повтор, інакше 502 `LLM_INVALID_RESPONSE`. Цикл обмежено 3 викликами.
4. `Missing := Required \ Keys(TR)`; якщо `(|Missing| ≥ 1) OR (TR.date_to − TR.date_from ≥ 7)` → 422.
5. `src := EMBEDDING`; `Q := Gemini.Embed(TR)`; якщо `Q.error ≠ null` → `src := FTS`, `τ_src := τ_FTS`, інакше `τ_src := τ`.
6. `C := SELECT … WHERE (dist ≤ R) AND (category ∈ TR.categories) AND (currency = TR.currency) AND OpenIn(...) AND (rel ≥ τ_src) ORDER BY rel DESC LIMIT 50`; `N := |C|`.
7. В одній транзакції: `INSERT TripRequest`; для `i := 1..N` — `INSERT TripCandidate(rank := i, relevance := C[i].rel, source := src)`.
8. Вивід 201, `candidates_count := N` (N = 0 допустимо; задачу для такого запиту відхиляє `POST /v1/trips` з кодом 422 `NO_CANDIDATES`).

```mermaid
flowchart TD
    S(["Початок"]) --> IN[/"Ввід: u, Text, Structured, StartPoint, R, Profile"/]
    IN --> C0{"(Text = null) AND (Structured = null)"}
    C0 -- Так --> E422A[/"Вивід: 422 VALIDATION_ERROR"/] --> F1(["Кінець"])
    C0 -- Ні --> C1{"Structured ≠ null"}
    C1 -- Так --> P1["TR := Structured; k := 0"]
    C1 -- Ні --> P2["T' := RedactPII(Text); k := 0"]
    P2 --> P3["Resp := Gemini.Parse(T')"]
    P3 --> C2{"Resp.error ≠ null"}
    C2 -- Так --> E503[/"Вивід: 503 LLM_UNAVAILABLE"/] --> F2(["Кінець"])
    C2 -- Ні --> C3{"ValidSchema(Resp) = TRUE"}
    C3 -- Ні --> P4["k := k + 1"]
    P4 --> C4{"k ≤ 2"}
    C4 -- Так --> P3
    C4 -- Ні --> E502[/"Вивід: 502 LLM_INVALID_RESPONSE"/] --> F3(["Кінець"])
    C3 -- Так --> P5["TR := Resp.data"]
    P1 --> P6
    P5 --> P6["Missing := Required \ Keys(TR)"]
    P6 --> C5{"(|Missing| ≥ 1) OR (TR.date_to − TR.date_from ≥ 7)"}
    C5 -- Так --> E422B[/"Вивід: 422 MISSING_FIELDS, Missing"/] --> F4(["Кінець"])
    C5 -- Ні --> P7["src := EMBEDDING; Q := Gemini.Embed(TR, RETRIEVAL_QUERY)"]
    P7 --> C6{"Q.error ≠ null"}
    C6 -- Так --> P8["src := FTS; τ_src := τ_FTS"]
    C6 -- Ні --> P9["τ_src := τ"]
    P8 --> P10
    P9 --> P10["C := SELECT Venue WHERE (dist(StartPoint, v) ≤ R) AND (v.category ∈ TR.categories) AND (v.currency = TR.budget.currency) AND OpenIn(v, TR.date_from, TR.date_to) AND (rel(v, src) ≥ τ_src) ORDER BY rel DESC LIMIT 50"]
    P10 --> P11["N := |C|; i := 1; BEGIN"]
    P11 --> P12["INSERT TripRequest(TR, candidates_degraded := (src = FTS))"]
    P12 --> C7{"i ≤ N"}
    C7 -- Так --> P13["INSERT TripCandidate(TR.id, C[i].venue_id, rank := i, relevance := C[i].rel, source := src)"]
    P13 --> P14["i := i + 1"] --> C7
    C7 -- Ні --> P15["COMMIT"]
    P15 --> OUT[/"Вивід: 201, TR, candidates_count := N"/] --> F5(["Кінець"])
```

#### 2.6.4.2. Алгоритм 2. Двофазне розв'язання TOPTW (Optimization Worker, Optimize Schedule Use Case)

Вхід: `job_id` з черги `optimization`. Вихід: стан задачі `SUCCESS | INFEASIBLE | TIMEOUT | FAILED`, маршрут і подія `OPTIMIZATION_FINISHED` в одній транзакції.

1. `J := JobStore.Get(job_id)`; якщо `J = null` → ACK. Якщо `J.status` термінальний → ACK (Idempotent Consumer, REL-03).
2. `a := J.attempts + 1`; якщо `a ≥ 4` → `FAILED`, `error_code := MAX_RETRIES`, публікація в `optimization.dead` (REL-06).
3. CAS-перехід у `RUNNING` за `version`; якщо `rows = 0` → ACK (задачу взяв інший worker).
4. `Cand := Candidates(J)`, `n := |Cand|`; якщо `n = 0` → `FAILED`, `NO_CANDIDATES`.
5. `M := Geo.Matrix(...)`; якщо помилка → `M := Haversine(...)`, `degraded := TRUE` (REL-04).
6. Для `i := 1..n`: `score[i] := round(S · (Cand[i].rel − τ_src))`; `Arcs[i] := {j : M[i][j] ≠ null}`; якщо `(|Arcs[i]| = 0) OR (M[0][i] = null)` → `x[i] := 0` (FUN-34).
7. Фаза 1: `(st1, Z1, Sol1) := Solve(MAX Σ score[i] · x[i], 20 с)`, `num_workers := 1`, фіксований `seed`. `st1 = INFEASIBLE` → `conflicts := Explain(assumptions)`; `st1 = UNKNOWN` → `TIMEOUT`.
8. Фаза 2: обмеження `Σ score[i] · x[i] ≥ ⌈(1 − ε) · Z1⌉`, підказка `Sol1`; `(st2, Sol2) := Solve(MIN Σ t[i][j] · y[i][j], 10 с)`. Якщо `NOT ((st2 = OPTIMAL) OR (st2 = FEASIBLE))` → `Sched := Sol1`, `st2 := st1`.
9. Транзакція: оновлення `optimization_jobs`, вставка `itineraries` / `itinerary_stops` (лише `SUCCESS`), `outbox`. Виняток → ROLLBACK і повтор із затримкою `2^(a − 1)` с.

Сумарний ліміт розв'язувача 30 с < `soft_time_limit` 35 с < `time_limit` 40 с < `visibility_timeout` 160 с (DC-05, ADR).

```mermaid
flowchart TD
    S(["Початок"]) --> IN[/"Ввід: job_id"/]
    IN --> P0["J := JobStore.Get(job_id)"]
    P0 --> C0{"J = null"}
    C0 -- Так --> A0["ACK; log JOB_NOT_FOUND"] --> F0(["Кінець"])
    C0 -- Ні --> C1{"J.status ∈ {SUCCESS, INFEASIBLE, TIMEOUT, FAILED}"}
    C1 -- Так --> A1["ACK (Idempotent Consumer)"] --> F1(["Кінець"])
    C1 -- Ні --> P1["a := J.attempts + 1"]
    P1 --> C2{"a ≥ 4"}
    C2 -- Так --> D1["J.status := FAILED; error_code := MAX_RETRIES; publish optimization.dead"] --> F2(["Кінець"])
    C2 -- Ні --> P2["rows := UPDATE J SET status := RUNNING, attempts := a, started_at := now(), version := version + 1 WHERE version = J.version"]
    P2 --> C2b{"rows = 0"}
    C2b -- Так --> A3["ACK (задачу взяв інший worker)"] --> F5(["Кінець"])
    C2b -- Ні --> P3["Cand := JobStore.Candidates(J.trip_request_id); n := |Cand|"]
    P3 --> C3{"n = 0"}
    C3 -- Так --> D2["J.status := FAILED; J.error_code := NO_CANDIDATES"] --> SAVE
    C3 -- Ні --> P4["degraded := FALSE; M := Geo.Matrix(StartPoint, Cand, Profile)"]
    P4 --> C4{"M.error ≠ null"}
    C4 -- Так --> P5["M := Haversine(StartPoint, Cand); degraded := TRUE"]
    C4 -- Ні --> P6
    P5 --> P6["i := 1"]
    P6 --> C5{"i ≤ n"}
    C5 -- Так --> P7["score[i] := round(S · (Cand[i].rel − τ_src)); Arcs[i] := {j : M[i][j] ≠ null}"]
    P7 --> C6{"(|Arcs[i]| = 0) OR (M[0][i] = null)"}
    C6 -- Так --> P8["x[i] := 0 (точку виключено)"]
    C6 -- Ні --> P9["x[i] ∈ {0, 1}"]
    P8 --> P10["i := i + 1"]
    P9 --> P10
    P10 --> C5
    C5 -- Ні --> P11["Model := Build(Cand, M, Slots, FUN-33 (а)–(є), assumptions); seed := const; workers := 1"]
    P11 --> P12["(st1, Z1, Sol1) := Solve(MAX Σ score[i] · x[i], limit := 20 с)"]
    P12 --> C7{"st1 = INFEASIBLE"}
    C7 -- Так --> D3["J.conflicts := Explain(Model.assumptions); J.status := INFEASIBLE"] --> SAVE
    C7 -- Ні --> C8{"st1 = UNKNOWN"}
    C8 -- Так --> D4["J.status := TIMEOUT"] --> SAVE
    C8 -- Ні --> P13["AddConstraint(Σ score[i] · x[i] ≥ ⌈(1 − ε) · Z1⌉); Hint(Sol1)"]
    P13 --> P14["(st2, Sol2) := Solve(MIN Σ t[i][j] · y[i][j], limit := 10 с)"]
    P14 --> C9{"(st2 = OPTIMAL) OR (st2 = FEASIBLE)"}
    C9 -- Так --> P15["Sched := Sol2"]
    C9 -- Ні --> P16["Sched := Sol1; st2 := st1"]
    P15 --> P17
    P16 --> P17["J.status := SUCCESS; J.phase1_status := st1; J.phase2_status := st2; valid_until := now() + TTL"]
    P17 --> SAVE["BEGIN; UPDATE optimization_jobs; INSERT itinerary, itinerary_stops (якщо SUCCESS); INSERT outbox(OPTIMIZATION_FINISHED); COMMIT"]
    SAVE --> C10{"Exception = null"}
    C10 -- Так --> A2["ACK"] --> F3(["Кінець"])
    C10 -- Ні --> R1["ROLLBACK; RETRY(countdown := 2^(a − 1) с)"] --> F4(["Кінець"])
```

#### 2.6.4.3. Алгоритм 3. Атомарне підтвердження маршруту (Booking Service, `PUT /v1/itineraries/{id}/confirmation`)

Вхід: `u`, `itinerary_id`, ключ `K`, тіло. Вихід: 201 з бронюваннями або код відмови; стан лічильників змінюється лише при 201.

1. `h := SHA256(Body)`; `Rec := IdemKeys.Get(u, ep, K)`. Якщо `Rec.request_hash ≠ h` → 422; якщо `(Rec.state = IN_PROGRESS) AND (вік ≤ 60 с)` → 409; якщо `Rec.state = COMPLETED` → збережена відповідь. Запис `IN_PROGRESS` фіксується окремою транзакцією, щоб ROLLBACK основної транзакції його не скасовував.
2. `attempt := 0`. `BEGIN`; `I := SELECT … FOR UPDATE` з умовою `user_id = u` (BOLA → 404). Якщо `I.confirmed_at ≠ null` → 409; якщо `now() ≥ I.valid_until` → 410.
3. `Slot := SORT_ASC(DISTINCT slot_id)`, `n := |Slot|`, `p := TripRequest(I.job_id).party_size`, `Conf := ∅`. Для `i := 1..n`: `rows := UPDATE slots SET booked := booked + p WHERE id = Slot[i] AND booked + p ≤ capacity AND lower(period) ≥ now()`; якщо `rows = 0` → `Conf := Conf ∪ {Slot[i]}`. Порядок зростання `slot_id` виключає взаємне блокування (DC-07).
4. Якщо `|Conf| ≥ 1` → ROLLBACK, 409 `SLOT_CONFLICT` з `conflicting_slot_ids := Conf`.
5. Для `j := 1..n`: `INSERT booking(status := CONFIRMED)`, `INSERT outbox(BOOKING_CONFIRMED)`. `I.confirmed_at := now()`; ключ ідемпотентності → `COMPLETED`; `COMMIT`.
6. Якщо `Err.SQLSTATE ∈ {40001, 40P01, 55P03}` → ROLLBACK, `attempt := attempt + 1`; при `attempt ≤ 3` — затримка з повним jitter і повтор з кроку 2, інакше 503. Інша помилка → 500.

```mermaid
flowchart TD
    S(["Початок"]) --> IN[/"Ввід: u, itinerary_id, K, Body"/]
    IN --> P0["h := SHA256(Body); ep := confirmItinerary"]
    P0 --> P1["Rec := IdemKeys.Get(u, ep, K)"]
    P1 --> C0{"Rec ≠ null"}
    C0 -- Так --> C1{"Rec.request_hash ≠ h"}
    C1 -- Так --> E422[/"Вивід: 422 IDEMPOTENCY_KEY_REUSED"/] --> F0(["Кінець"])
    C1 -- Ні --> C2{"(Rec.state = IN_PROGRESS) AND (now() − Rec.created_at ≤ 60 с)"}
    C2 -- Так --> E409A[/"Вивід: 409 IDEMPOTENCY_IN_PROGRESS"/] --> F1(["Кінець"])
    C2 -- Ні --> C3{"Rec.state = COMPLETED"}
    C3 -- Так --> OUT0[/"Вивід: Rec.response_code, Rec.response_body"/] --> F2(["Кінець"])
    C3 -- Ні --> P2
    C0 -- Ні --> P2["UPSERT IdemKeys(u, ep, K, h, state := IN_PROGRESS) — окрема транзакція"]
    P2 --> P3["attempt := 0"]
    P3 --> P4["BEGIN; I := SELECT itinerary WHERE id = itinerary_id AND user_id = u FOR UPDATE"]
    P4 --> C4{"I = null"}
    C4 -- Так --> RB1["ROLLBACK; resp := 404"] --> FIN
    C4 -- Ні --> C5{"I.confirmed_at ≠ null"}
    C5 -- Так --> RB2["ROLLBACK; resp := 409 ALREADY_CONFIRMED"] --> FIN
    C5 -- Ні --> C6{"now() ≥ I.valid_until"}
    C6 -- Так --> RB3["ROLLBACK; resp := 410 GONE"] --> FIN
    C6 -- Ні --> P5["Slot := SORT_ASC(DISTINCT {I.stops[k].slot_id : slot_id ≠ null}); n := |Slot|; p := TripRequest(I.job_id).party_size; Conf := ∅; i := 1"]
    P5 --> C7{"i ≤ n"}
    C7 -- Так --> P6["rows := UPDATE slots SET booked := booked + p WHERE id = Slot[i] AND booked + p ≤ capacity AND lower(period) ≥ now()"]
    P6 --> C8{"rows = 0"}
    C8 -- Так --> P7["Conf := Conf ∪ {Slot[i]}"]
    C8 -- Ні --> P8
    P7 --> P8["i := i + 1"] --> C7
    C7 -- Ні --> C9{"|Conf| ≥ 1"}
    C9 -- Так --> RB4["ROLLBACK; resp := 409 SLOT_CONFLICT, conflicting_slot_ids := Conf"] --> FIN
    C9 -- Ні --> P9["j := 1"]
    P9 --> C10{"j ≤ n"}
    C10 -- Так --> P10["B[j] := INSERT booking(u, Slot[j], p, status := CONFIRMED); INSERT outbox(BOOKING_CONFIRMED, B[j].id)"]
    P10 --> P11["j := j + 1"] --> C10
    C10 -- Ні --> P12["I.confirmed_at := now(); resp := 201, B; UPDATE IdemKeys SET state := COMPLETED, response := resp"]
    P12 --> P13["COMMIT; Err := помилка на будь-якому кроці BEGIN…COMMIT"]
    P13 --> C13{"Err = null"}
    C13 -- Так --> FIN
    C13 -- Ні --> C11{"Err.SQLSTATE ∈ {40001, 40P01, 55P03}"}
    C11 -- Ні --> RB6["ROLLBACK; resp := 500 INTERNAL"] --> FIN
    C11 -- Так --> P14["ROLLBACK; attempt := attempt + 1"]
    P14 --> C12{"attempt ≤ 3"}
    C12 -- Так --> P15["sleep(random(0, 2^attempt · 50 мс))"] --> P4
    C12 -- Ні --> RB5["resp := 503 RETRY_LATER"] --> FIN
    FIN["IF resp.code ≠ 201 THEN IdemKeys(u, ep, K).state := COMPLETED, response := resp (окрема транзакція)"] --> OUT[/"Вивід: resp"/] --> F3(["Кінець"])
```

#### 2.6.4.4. Обробка граничних випадків

| Випадок | Алгоритм | Поведінка |
| --- | --- | --- |
| Порожній запит, неповні поля | 1 | 422 з переліком `missing_fields` |
| LLM недоступний / невалідна відповідь | 1 | 503 (клієнт переходить на структуровану форму) / 502 після 3 викликів |
| Embeddings недоступні | 1 | FTS з окремим порогом `τ_FTS`, `candidates_degraded = true` |
| 0 кандидатів | 1, 2 | `POST /v1/trips` → 422; в Optimization Worker захисна гілка `FAILED NO_CANDIDATES` |
| Повторна доставка задачі після SIGKILL | 2 | Термінальний статус → ACK; CAS за `version` виключає подвійне виконання |
| Вичерпання повторів | 2 | `a ≥ 4` → `FAILED`, dead-letter |
| Mapbox недоступний або `null` у матриці | 2 | Haversine + `degraded`; дуги `null` і недосяжні точки виключаються |
| Фаза 1 без розв'язку в межах ліміту | 2 | `TIMEOUT` (стан CP-SAT `UNKNOWN`) |
| Фаза 2 не знайшла розв'язку | 2 | Повертається розв'язок фази 1 |
| Конкурентне бронювання одного слота | 3 | Атомарний UPDATE з умовою місткості; рівно `C` успіхів (REL-01) |
| Deadlock / serialization failure / lock timeout | 3 | ≤ 3 повтори з jitter, далі 503 |
| Прострочений розклад | 3 | 410 |
| Маршрут без слотів (`n = 0`) | 3 | Підтвердження без бронювань, 201 з порожнім `bookings` |

## 2.7. Проєктування та моделювання баз даних

Шар збереження даних реалізовано в одному інстансі PostgreSQL 17 (контейнер PostgreSQL, C4 рівень 2) з розширеннями `pgvector` ≥ 0.8 (HNSW), `cube`, `earthdistance`, `btree_gist`, `pg_trgm`, `citext`. Кожна таблиця має один сервіс-власник (принцип «один власник даних», 2.2.2); зовнішні ключі між доменами діють на рівні СУБД, доступ сервісу до таблиць іншого домену виконується лише через API власника. Redis не зберігає доменних даних: брокер містить лише `job_id` / `event_id`, кеш — матриці часу переміщення і лічильники rate limiting (DC-04).

> Трасування: вимоги — [srs.md](./srs.md) (FUN, NFR, Додатки A–C); архітектурні рішення — [adr/](./adr/); контейнери — підрозділ 2.2 цього файлу.

### 2.7.1. Логіко-фізична схема (ERD, Mermaid.js)

```mermaid
erDiagram
    users ||--o{ refresh_tokens : "issues"
    users ||--o{ venues : "owns (owner)"
    venues ||--o{ staff_members : "employs"
    users ||--o| staff_members : "works as"
    users ||--o| telegram_links : "links"
    venues ||--o{ venue_opening_hours : "has"
    venues ||--o| venue_embeddings : "embedded as"
    venues ||--o{ resources : "provides"
    resources ||--o{ slots : "split into"
    users ||--o{ trip_requests : "submits"
    trip_requests ||--o{ trip_candidates : "selects"
    venues ||--o{ trip_candidates : "is candidate"
    trip_requests ||--o{ optimization_jobs : "solved by"
    optimization_jobs ||--o| itineraries : "produces"
    itineraries ||--|{ itinerary_stops : "contains"
    venues ||--o{ itinerary_stops : "visited at"
    slots |o--o{ itinerary_stops : "planned in"
    slots ||--o{ bookings : "reserved by"
    itinerary_stops |o--o| bookings : "confirmed as"
    users |o--o{ bookings : "holds"
    bookings ||--o| reviews : "reviewed in"
    users |o--o{ reviews : "writes"
    outbox ||--o{ notification_deliveries : "delivered as"
    users ||--o{ idempotency_keys : "sends"

    users {
        uuid id PK
        citext email UK
        text password_hash
        user_role role
        timestamptz created_at
        timestamptz updated_at
    }
    staff_members {
        uuid user_id PK, FK "role = staff"
        uuid venue_id FK
        timestamptz created_at
    }
    refresh_tokens {
        uuid id PK
        uuid user_id FK
        uuid family_id
        uuid parent_id FK "self, NULL for first token"
        bytea token_hash UK "SHA-256, 32 bytes"
        timestamptz issued_at
        timestamptz expires_at
        timestamptz used_at
        timestamptz revoked_at
    }
    telegram_links {
        uuid user_id PK, FK
        bigint chat_id UK
        bytea link_token_hash UK
        timestamptz link_token_expires_at
        timestamptz consent_at
        timestamptz revoked_at
    }
    venues {
        uuid id PK
        uuid owner_id FK
        varchar name "200"
        varchar address "500"
        venue_category category
        text timezone "IANA"
        smallint visit_duration_min
        numeric price_amount "12,2"
        char currency "ISO 4217"
        text description
        float8 lat
        float8 lon
        tsvector search_tsv "GENERATED"
        integer version
        timestamptz created_at
        timestamptz updated_at
        timestamptz deleted_at
    }
    venue_opening_hours {
        uuid id PK
        uuid venue_id FK
        smallint weekday "ISO 1..7"
        time opens_at
        time closes_at
    }
    venue_embeddings {
        uuid venue_id PK, FK
        text model_id
        vector embedding "768"
        timestamptz updated_at
    }
    resources {
        uuid id PK
        uuid venue_id FK
        resource_type type
        varchar name "200"
        integer default_capacity
        uuid staff_user_id FK "STAFF_TIME only"
        timestamptz created_at
        timestamptz updated_at
        timestamptz deleted_at
    }
    slots {
        uuid id PK
        uuid resource_id FK
        tstzrange period "EXCLUDE gist"
        integer capacity
        integer booked
        timestamptz created_at
        timestamptz updated_at
    }
    trip_requests {
        uuid id PK
        uuid user_id FK
        varchar redacted_text "1000, PII redacted"
        date date_from
        date date_to
        numeric budget_amount "12,2"
        char currency "ISO 4217"
        venue_category_arr categories
        trip_pace pace
        smallint party_size
        float8 start_lat
        float8 start_lon
        travel_profile profile
        boolean candidates_degraded "FTS fallback used"
        timestamptz created_at
    }
    trip_candidates {
        uuid trip_request_id PK, FK
        uuid venue_id PK, FK
        smallint rank
        real relevance "cos or ts_rank, 0..1"
        score_source source
    }
    optimization_jobs {
        uuid id PK
        uuid user_id FK
        uuid trip_request_id FK
        job_status status
        smallint attempts
        solver_status phase1_status
        solver_status phase2_status
        integer objective_z1
        integer travel_time_total_s
        boolean degraded
        jsonb conflicts
        varchar error_code "64"
        integer version
        timestamptz created_at
        timestamptz started_at
        timestamptz finished_at
        timestamptz updated_at
    }
    itineraries {
        uuid id PK
        uuid job_id FK, UK
        uuid user_id FK
        timestamptz valid_until
        timestamptz confirmed_at
        timestamptz created_at
    }
    itinerary_stops {
        uuid id PK
        uuid itinerary_id FK
        smallint day_index
        smallint seq
        uuid venue_id FK
        uuid slot_id FK "NULL if venue has no slots"
        timestamptz arrive_at
        timestamptz depart_at
        integer travel_from_prev_s
    }
    bookings {
        uuid id PK
        uuid user_id FK "SET NULL on account deletion"
        uuid slot_id FK
        uuid itinerary_stop_id FK, UK
        smallint party_size
        booking_status status
        uuid completed_by FK
        integer version
        timestamptz created_at
        timestamptz updated_at
        timestamptz cancelled_at
        timestamptz completed_at
        timestamptz reminder_sent_at
    }
    reviews {
        uuid id PK
        uuid booking_id FK, UK
        uuid author_id FK "SET NULL on account deletion"
        smallint rating "1..5"
        varchar body "1000"
        timestamptz created_at
    }
    idempotency_keys {
        uuid user_id PK, FK
        varchar endpoint PK "128"
        uuid key PK
        bytea request_hash "SHA-256"
        idem_state state
        smallint response_code
        jsonb response_body
        timestamptz created_at
        timestamptz expires_at
    }
    outbox {
        uuid id PK "event_id"
        event_type type
        varchar aggregate_type "32"
        uuid aggregate_id
        jsonb payload
        timestamptz created_at
        timestamptz published_at
    }
    notification_deliveries {
        uuid event_id PK, FK
        uuid user_id PK
        timestamptz sent_at
    }
    audit_log {
        bigint id PK "IDENTITY"
        uuid user_id "no FK, survives deletion"
        varchar action "64"
        varchar entity "64"
        uuid entity_id
        uuid correlation_id
        timestamptz created_at
    }
    deleted_user_ids {
        uuid user_id PK
        timestamptz deleted_at
    }
```

### 2.7.2. Загальні правила моделювання

| Правило | Рішення | Обґрунтування |
| --- | --- | --- |
| Первинні ключі | `uuid` (UUID v7, генерується застосунком) | Невгадувані ідентифікатори в API (BOLA, FUN-04); часова впорядкованість v7 зменшує фрагментацію B-Tree порівняно з v4 |
| Час | `timestamptz` (UTC); `date` лише для календарних меж поїздки; `time` + IANA `timezone` для графіків роботи | SRS-FUN-22, FUN-27; виключає помилки переходу на літній час |
| Гроші | `numeric(12,2)` + `char(3)` ISO 4217 | Точна десяткова арифметика; `float` для грошей заборонено |
| Переліки | Типи `ENUM` PostgreSQL (перелік значень — 2.7.4) | Збіг із `enum` в OpenAPI (2.5) і Додатком C SRS |
| Обмежені рядки | `varchar(n)` з довжиною зі SRS; `text` лише для неструктурованих описів | FUN-05 (1000), FUN-20 (1000) |
| Soft delete | `deleted_at` лише для `venues`, `resources` | Збереження історії бронювань; `users` видаляються фізично за Додатком B SRS (PRIV-04) |
| Оптимістичне блокування | `version integer` у `venues`, `optimization_jobs`, `bookings` | `UPDATE … WHERE version = :v` виключає втрачене оновлення |
| Аудит | `created_at`, `updated_at` (тригер); `audit_log` для змін ролей, ресурсів, слотів, статусів | SEC-10 |

### 2.7.3. Специфікація таблиць

**Домен Auth Service**

`users` — облікові записи.

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | Ідентифікатор користувача |
| email | citext | NOT NULL, UNIQUE | Регістронезалежний email |
| password_hash | text | NOT NULL | Argon2id (SEC-02), формат PHC |
| role | user_role | NOT NULL | `traveler`, `owner`, `staff`; `staff` не призначається самореєстрацією (FUN-01) |
| created_at, updated_at | timestamptz | NOT NULL DEFAULT now() | Технічні поля |

`staff_members` — прив'язка персоналу до закладу (FUN-19, FUN-23).

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| user_id | uuid | PK, FK → users ON DELETE CASCADE | Користувач із роллю `staff` (перевіряється тригером) |
| venue_id | uuid | NOT NULL, FK → venues ON DELETE RESTRICT | Заклад; джерело істини для перевірки FUN-19 (не claims токена) |
| created_at | timestamptz | NOT NULL | — |

`refresh_tokens` — одноразові refresh-токени з виявленням повторного використання (FUN-24, SEC-01).

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| user_id | uuid | NOT NULL, FK → users ON DELETE CASCADE | Власник |
| family_id | uuid | NOT NULL | Родина ротації; відкликається повністю при повторному використанні |
| parent_id | uuid | FK → refresh_tokens, NULL | Попередній токен ланцюжка |
| token_hash | bytea | NOT NULL, UNIQUE, CHECK length = 32 | SHA-256; відкритий токен не зберігається |
| issued_at, expires_at | timestamptz | NOT NULL; expires_at ≤ issued_at + 7 діб | Абсолютний строк |
| used_at, revoked_at | timestamptz | NULL | Факт використання / відкликання |

`telegram_links` — згода і прив'язка Telegram (FUN-41, FUN-43).

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| user_id | uuid | PK, FK → users ON DELETE CASCADE | — |
| chat_id | bigint | UNIQUE, NULL | Видаляється (`NULL`) при відкликанні згоди |
| link_token_hash | bytea | UNIQUE, NULL | Хеш одноразового deep-link токена |
| link_token_expires_at | timestamptz | NULL | TTL токена прив'язки |
| consent_at, revoked_at | timestamptz | NULL | Явна згода / відкликання |

**Домен Booking Service**

`venues` — заклади (FUN-27, FUN-28).

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| owner_id | uuid | NOT NULL, FK → users ON DELETE RESTRICT | Орендар; фільтр базового репозиторію (DC-10) |
| name | varchar(200) | NOT NULL | — |
| address | varchar(500) | NOT NULL | Вхід для геокодування (FUN-13) |
| category | venue_category | NOT NULL | — |
| timezone | text | NOT NULL, CHECK ∈ pg_timezone_names | IANA |
| visit_duration_min | smallint | NOT NULL, CHECK 5…720 | Тривалість візиту (обмеження (б) FUN-33) |
| price_amount | numeric(12,2) | NOT NULL, CHECK ≥ 0 | Ціна за особу |
| currency | char(3) | NOT NULL, CHECK ~ '^[A-Z]{3}$' | ISO 4217 |
| description | text | NULL, CHECK length ≤ 5000 | Вхід для embeddings |
| lat, lon | float8 | NOT NULL, CHECK діапазону | Результат Mapbox Geocoding (`permanent=true`) |
| search_tsv | tsvector | GENERATED ALWAYS … STORED | `to_tsvector('simple', name ‖ description)` для деградації REL-04 |
| version | integer | NOT NULL DEFAULT 0 | Оптимістичне блокування |
| created_at, updated_at, deleted_at | timestamptz | deleted_at NULL | Soft delete |

`venue_opening_hours` — графік роботи; нічний інтервал зберігається двома рядками.

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| venue_id | uuid | NOT NULL, FK → venues ON DELETE CASCADE | — |
| weekday | smallint | NOT NULL, CHECK 1…7 | ISO 8601 |
| opens_at, closes_at | time | NOT NULL, CHECK opens_at < closes_at | Локальний час закладу |

`venue_embeddings` — вектори закладів (FUN-07, FUN-31). Винесено з `venues`: рядок `vector(768)` займає ≈ 3 КБ; окрема таблиця не збільшує обсяг читання каталогу (PERF-01) і дозволяє переіндексацію за `model_id`.

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| venue_id | uuid | PK, FK → venues ON DELETE CASCADE | — |
| model_id | text | NOT NULL | Напр. `gemini-embedding-2` |
| embedding | vector(768) | NOT NULL | L2-нормалізований вектор |
| updated_at | timestamptz | NOT NULL | — |

`resources` — бронювальні ресурси (FUN-16).

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| venue_id | uuid | NOT NULL, FK → venues ON DELETE RESTRICT | — |
| type | resource_type | NOT NULL | — |
| name | varchar(200) | NOT NULL | — |
| default_capacity | integer | NOT NULL, CHECK ≥ 1 | Значення за замовчуванням для нових слотів (FUN-37) |
| staff_user_id | uuid | FK → users ON DELETE SET NULL, NULL | Лише для `STAFF_TIME` (CHECK) |
| created_at, updated_at, deleted_at | timestamptz | — | Soft delete дозволено лише без активних бронювань (409) |

`slots` — часові слоти ресурсу.

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| resource_id | uuid | NOT NULL, FK → resources ON DELETE RESTRICT | — |
| period | tstzrange | NOT NULL, `EXCLUDE USING gist (resource_id WITH =, period WITH &&)` | Неперекриття слотів (FUN-37, DC-07) |
| capacity | integer | NOT NULL, CHECK ≥ 1 | Місткість конкретного слота |
| booked | integer | NOT NULL DEFAULT 0, CHECK 0 ≤ booked ≤ capacity | Інваріант REL-01 на рівні СУБД |
| created_at, updated_at | timestamptz | — | — |

`bookings` — бронювання (FUN-17–FUN-19, FUN-39).

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| user_id | uuid | FK → users ON DELETE SET NULL | Анонімізація за Додатком B |
| slot_id | uuid | NOT NULL, FK → slots ON DELETE RESTRICT | Заклад визначається через slot → resource → venue |
| itinerary_stop_id | uuid | UNIQUE, FK → itinerary_stops ON DELETE SET NULL | Зв'язок із маршрутом |
| party_size | smallint | NOT NULL, CHECK 1…20 | Скільки місць займає бронювання |
| status | booking_status | NOT NULL | Переходи — Додаток C.2 |
| completed_by | uuid | FK → users ON DELETE SET NULL | Хто з `staff` підтвердив візит |
| version | integer | NOT NULL DEFAULT 0 | — |
| created_at, updated_at | timestamptz | NOT NULL | — |
| cancelled_at, completed_at | timestamptz | CHECK узгодженості зі `status` | — |
| reminder_sent_at | timestamptz | NULL | Стан нагадування для Celery beat (ADR, захід 4) |

`reviews` — відгуки (FUN-20).

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| booking_id | uuid | NOT NULL, UNIQUE, FK → bookings ON DELETE CASCADE | Один відгук на бронювання; статус `COMPLETED` перевіряє сервіс у транзакції |
| author_id | uuid | FK → users ON DELETE SET NULL | — |
| rating | smallint | NOT NULL, CHECK 1…5 | — |
| body | varchar(1000) | NOT NULL | — |
| created_at | timestamptz | NOT NULL | — |

**Домен Recommendation Service і Optimization Worker**

`trip_requests` — структурований намір (FUN-05).

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| user_id | uuid | NOT NULL, FK → users ON DELETE CASCADE | — |
| redacted_text | varchar(1000) | NULL | Текст після редакції PII (PRIV-01); NULL для структурованої форми |
| date_from, date_to | date | NOT NULL, CHECK date_to − date_from ∈ [0, 6] | 1–7 днів |
| budget_amount | numeric(12,2) | NOT NULL, CHECK > 0 | — |
| currency | char(3) | NOT NULL | Кандидати фільтруються за збігом валюти |
| categories | venue_category[] | NOT NULL DEFAULT '{}' | — |
| pace | trip_pace | NOT NULL DEFAULT 'NORMAL' | — |
| party_size | smallint | NOT NULL, CHECK 1…20 | — |
| start_lat, start_lon | float8 | NOT NULL | Не передаються до Gemini (FUN-05) |
| profile | travel_profile | NOT NULL DEFAULT 'WALKING' | Профіль Mapbox Matrix (FUN-14) |
| candidates_degraded | boolean | NOT NULL | Використано FTS замість embeddings |
| created_at | timestamptz | NOT NULL | — |

`trip_candidates` — знімок відібраних кандидатів (FUN-08); робить задачу відтворюваною: Optimization Worker не звертається до Gemini.

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| trip_request_id | uuid | PK, FK → trip_requests ON DELETE CASCADE | — |
| venue_id | uuid | PK, FK → venues ON DELETE RESTRICT | — |
| rank | smallint | NOT NULL, CHECK 1…50 | Позиція за спаданням релевантності |
| relevance | real | NOT NULL, CHECK 0…1 | `cos_i` або нормалізований `ts_rank` |
| source | score_source | NOT NULL | `EMBEDDING` або `FTS` |

`optimization_jobs` — джерело істини статусу задачі (FUN-11).

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | `job_id` у повідомленні брокера |
| user_id | uuid | NOT NULL, FK → users ON DELETE CASCADE | — |
| trip_request_id | uuid | NOT NULL, FK → trip_requests ON DELETE CASCADE | — |
| status | job_status | NOT NULL DEFAULT 'PENDING' | Додаток C.1 |
| attempts | smallint | NOT NULL DEFAULT 0, CHECK 0…4 | Лічильник доставок (REL-06) |
| phase1_status, phase2_status | solver_status | NULL | `OPTIMAL` / `FEASIBLE` |
| objective_z1 | integer | NULL | Z1* фази 1 |
| travel_time_total_s | integer | NULL, CHECK ≥ 0 | Ціль фази 2 |
| degraded | boolean | NOT NULL DEFAULT false | Haversine або FTS |
| conflicts | jsonb | NULL, CHECK jsonb_typeof = 'array' | `[{constraint_id, type, entities}]` (FUN-12) |
| error_code | varchar(64) | NULL | Для `FAILED`, `TIMEOUT` |
| version | integer | NOT NULL DEFAULT 0 | CAS при переході `PENDING → RUNNING` |
| created_at, started_at, finished_at, updated_at | timestamptz | — | Метрики тривалості |

`itineraries`, `itinerary_stops` — результат розв'язання.

| Таблиця.Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| itineraries.id | uuid | PK | — |
| itineraries.job_id | uuid | NOT NULL, UNIQUE, FK → optimization_jobs ON DELETE CASCADE | Створюється лише для `SUCCESS` |
| itineraries.user_id | uuid | NOT NULL, FK → users ON DELETE CASCADE | Перевірка власника (FUN-38) |
| itineraries.valid_until | timestamptz | NOT NULL | TTL розкладу (FUN-36, TBD-05) |
| itineraries.confirmed_at | timestamptz | NULL | Повторне підтвердження → 409 |
| itinerary_stops.itinerary_id | uuid | NOT NULL, FK ON DELETE CASCADE; UNIQUE (itinerary_id, day_index, seq) | — |
| itinerary_stops.day_index | smallint | CHECK 0…6 | День поїздки |
| itinerary_stops.seq | smallint | CHECK ≥ 0 | Порядок відвідування |
| itinerary_stops.venue_id | uuid | NOT NULL, FK → venues | — |
| itinerary_stops.slot_id | uuid | FK → slots, NULL | NULL для закладу без слотів |
| itinerary_stops.arrive_at, depart_at | timestamptz | CHECK arrive_at < depart_at | — |
| itinerary_stops.travel_from_prev_s | integer | CHECK ≥ 0 | — |

**Інфраструктурні таблиці**

| Таблиця | Ключові поля | Призначення |
| --- | --- | --- |
| `idempotency_keys` | PK (user_id, endpoint, key); request_hash bytea(32); state idem_state; response_code smallint; response_body jsonb; expires_at = created_at + 24 год | REL-01: повтор → збережений результат; інше тіло → 422; `IN_PROGRESS` → 409 |
| `outbox` | id uuid PK (`event_id`); type event_type; aggregate_type varchar(32); aggregate_id uuid; payload jsonb (без PII); published_at NULL | Transactional Outbox (FUN-40, DC-08) |
| `notification_deliveries` | PK (event_id, user_id); sent_at | Дедуплікація доставки at-least-once (REL-07) |
| `audit_log` | id bigint IDENTITY; user_id uuid без FK; action, entity varchar(64); entity_id; correlation_id; created_at | SEC-10; без FK, щоб запис переживав видалення користувача |
| `deleted_user_ids` | user_id PK; deleted_at | PRIV-04: повторне застосування видалення після відновлення з копії |

### 2.7.4. Типи ENUM

| Тип | Значення |
| --- | --- |
| user_role | traveler, owner, staff |
| venue_category | HOTEL, RESTAURANT, CAFE, MUSEUM, SHOP, PARK, EVENT, TOUR |
| resource_type | ROOM, TABLE, TOUR_SEAT, STAFF_TIME |
| trip_pace | RELAXED, NORMAL, INTENSIVE |
| travel_profile | WALKING, DRIVING |
| score_source | EMBEDDING, FTS |
| job_status | PENDING, RUNNING, SUCCESS, INFEASIBLE, TIMEOUT, FAILED |
| solver_status | OPTIMAL, FEASIBLE |
| booking_status | CONFIRMED, COMPLETED, CANCELLED |
| idem_state | IN_PROGRESS, COMPLETED |
| event_type | BOOKING_CONFIRMED, BOOKING_CANCELLED, BOOKING_COMPLETED, OPTIMIZATION_FINISHED |

### 2.7.5. План індексування

| Таблиця | Індекс | Тип | Запит / вимога |
| --- | --- | --- | --- |
| venue_embeddings | `(embedding vector_cosine_ops)`, m = 16, ef_construction = 64; сесійно `hnsw.ef_search = 100`, `hnsw.iterative_scan = relaxed_order` | HNSW | ANN top-50 з фільтрами (FUN-08, PERF-02) |
| venues | `(ll_to_earth(lat, lon)) WHERE deleted_at IS NULL` | GiST (earthdistance) | Радіус від start_point (FUN-08, FUN-28) |
| venues | `(category) WHERE deleted_at IS NULL` | B-Tree | Фільтр каталогу |
| venues | `(owner_id)` | B-Tree | Фільтр орендаря DC-10 |
| venues | `(search_tsv)`; `(name gin_trgm_ops)` | GIN | Деградація REL-04 (`simple` + `pg_trgm`) |
| venue_opening_hours | `(venue_id, weekday)` | B-Tree | Фільтр «відкрито в інтервалі» |
| slots | `EXCLUDE (resource_id =, period &&)` | GiST (btree_gist) | Неперекриття; пошук слотів ресурсу |
| slots | `(lower(period))` | B-Tree | Вибірка нагадувань [T+59, T+60] хв (FUN-22) |
| bookings | `(user_id, created_at DESC, id)` | B-Tree | Keyset-пагінація `GET /v1/bookings` |
| bookings | `(slot_id) WHERE status = 'CONFIRMED' AND reminder_sent_at IS NULL` | B-Tree, partial | Celery beat нагадувань; перевірка активних бронювань перед видаленням слота |
| optimization_jobs | `(user_id) WHERE status IN ('PENDING','RUNNING')` | B-Tree, partial | Ліміт 2 активних задач (SEC-07) |
| optimization_jobs | `(updated_at) WHERE status IN ('PENDING','RUNNING')` | B-Tree, partial | Фоновий процес застарілих задач |
| refresh_tokens | `UNIQUE (token_hash)`; `(family_id)` | B-Tree | Оновлення пари; відкликання родини |
| outbox | `(created_at) WHERE published_at IS NULL` | B-Tree, partial | Вибірка Outbox Relay |
| idempotency_keys | `(expires_at)` | B-Tree | Очищення ключів старших за 24 год |
| audit_log | `(created_at)`; `(entity, entity_id)` | BRIN; B-Tree | Append-only журнал; пошук історії сутності |

## 2.8. Інтеграційний аудит та верифікація цілісності доменів

### 2.8.1. Метод

Перехресно звірено три артефакти: схему даних (2.7), контракт `openapi.yaml` (2.5) і алгоритми 1–3 (2.6.4), а також їх відповідність SRS v0.2, C4 (2.2–2.3) і ADR брокера. Інструментальні перевірки:

| Перевірка | Інструмент | Результат |
| --- | --- | --- |
| Синтаксис і рендеринг 4 діаграм Mermaid | `@mermaid-js/mermaid-cli` (`mmdc`) | 4 / 4 відрендерено без помилок |
| Парсинг YAML, розв'язання всіх `$ref` | PyYAML + власний скрипт | 0 розірваних посилань |
| Валідність усіх схем `components.schemas` як JSON Schema 2020-12 | `jsonschema` (Draft202012Validator) | 0 помилок |
| Унікальність `operationId`, відповідність path-параметрів шаблону шляху, наявність 401 / 429 у кожній операції, CSRF у змінювальних методах | власний скрипт | 8 операцій, 0 порушень |

Повна валідація за метасхемою OpenAPI 3.1 (Spectral або `openapi-spec-validator`) додається в CI (MNT-02) і виконується в Розділі 3.

### 2.8.2. Виявлені розбіжності та їх усунення

| ID | Тип | Розбіжність | Виправлення | Змінені артефакти |
| --- | --- | --- | --- | --- |
| IM-01 | API ↔ NFR | За SRS Додаток A `POST /v1/trips` одночасно викликає Gemini (FUN-05) і повинен відповідати 202 за p95 ≤ 100 мс (PERF-03); виклик LLM робить поріг недосяжним | Операцію розділено: `POST /v1/trip-requests` (синхронно: LLM, ANN, знімок кандидатів) і `POST /v1/trips` (лише запис задачі і публікація) | openapi.yaml, ERD (`trip_candidates`), SRS Додаток A |
| IM-02 | API ↔ Data | Шлях `/v1/routes/{id}/confirm` у SRS не відповідає сутності `itineraries`; дієслово в шляху порушує REST-іменування | `PUT /v1/itineraries/{id}/confirmation`; аналогічно `/bookings/{id}/cancellation`, `/completion` | openapi.yaml, SRS Додаток A |
| IM-03 | Logic ↔ Data | Алгоритм 3 використовував `I.party_size`, але в `itineraries` такого поля немає | `p := TripRequest(I.job_id).party_size`; дублювання поля в `itineraries` відхилено (порушення 3NF) | Алгоритм 3 |
| IM-04 | Data (цикл FK) | `users.venue_id → venues` і `venues.owner_id → users` утворювали циклічну залежність | Прив'язку персоналу винесено в `staff_members(user_id PK, venue_id)` | ERD, специфікація таблиць |
| IM-05 | Logic ↔ API | Алгоритм 2 повертав `INFEASIBLE` з конфліктом `NO_CANDIDATES`, якого немає в `ConstraintType` API | 0 кандидатів відсікається в `POST /v1/trips` (422 `NO_CANDIDATES`); в Optimization Worker — `FAILED` з `error_code` | Алгоритм 2, openapi.yaml |
| IM-06 | Logic ↔ Data | Обмеження бюджету (г) FUN-33 сумує ціни різних валют | Кандидати фільтруються за `venues.currency = trip_requests.currency`; конвертацію валют виключено з меж | Алгоритм 1, ERD |
| IM-07 | Logic ↔ SRS | Поріг `τ` визначено для `cos_i`; при деградації на FTS (FUN-35) розподіл `ts_rank` інший | Введено окремий поріг `τ_FTS` і поле `trip_candidates.source` | Алгоритм 1, 2; ERD; TBD-15 |
| IM-08 | API ↔ Data | `Booking.venue_id` у відповіді API не має відповідного стовпця в `bookings` | Поле обчислюється з'єднанням slot → resource → venue; денормалізацію не додано | Специфікація 2.7.3 |
| IM-09 | Logic ↔ Data | Лічильник спроб у алгоритмі 2 не зберігався в БД, тож перевірка `attempts ≥ 4` не переживала перезапуск Optimization Worker | `attempts := a` записується в тому самому CAS-оновленні, що й `RUNNING` | Алгоритм 2 |
| IM-10 | Logic (транзакції) | Збереження відповіді ідемпотентності для відмов (409, 410) у тій самій транзакції скасовувалося ROLLBACK | Запис `IN_PROGRESS` і фіксація відмови виконуються окремими транзакціями | Алгоритм 3 |

### 2.8.3. Production Readiness Report

| Критерій | Стан |
| --- | --- |
| Кожне поле запитів і відповідей API має джерело в схемі даних (стовпець або детерміноване з'єднання) | Виконано |
| Типи узгоджені: UUID ↔ `uuid`, `date-time` ↔ `timestamptz`, `date` ↔ `date`, Money (десятковий рядок за `pattern` схеми `Money`) ↔ `numeric(12,2)`, enum API ↔ ENUM PostgreSQL | Виконано |
| Статуси задач і бронювань однакові в Додатку C SRS, ENUM схеми, OpenAPI і алгоритмах | Виконано |
| Кожна змінна алгоритмів 1–3 (`rel`, `source`, `attempts`, `version`, `valid_until`, `confirmed_at`, `booked`, `capacity`, `party_size`) зафіксована в схемі | Виконано |
| Цикли алгоритмів обмежені (≤ 3 виклики LLM, ≤ 3 повтори транзакції, ≤ 4 доставки задачі, ліміт CP-SAT 30 с) | Виконано |
| Критичні блокери (showstoppers) | Відсутні |

Висновок: специфікації шару даних, API-контрактів і логіки критичних вузлів узгоджені між собою та з SRS v0.2 і придатні до передачі в реалізацію (Розділ 3) за умови внесення до SRS змін, наведених нижче.

Зміни, які потрібно перенести в SRS (v0.3):

- Додаток A: `POST /v1/trip-requests`; `PUT /v1/itineraries/{id}/confirmation`; `PUT /v1/bookings/{id}/cancellation`, `/completion`; `GET /v1/itineraries/{id}`.
- TBD-15: значення `τ_FTS` для деградованого відбору.
- FUN-08: явна умова збігу валюти закладу і бюджету.

Залишкові ризики (не блокери): час побудови моделі CP-SAT для екземпляра (б) 50 кандидатів не виміряно і разом із 30 с розв'язання може наблизитися до `soft_time_limit` 35 с (перевірка — PERF-04 harness); поведінка `hnsw.iterative_scan` при селективних фільтрах підлягає бенчмарку (TBD-12).

## Висновки до розділу 2

У розділі обґрунтовано архітектуру Roame як сервісно-орієнтовану систему, що розгортається на одному вузлі (4 vCPU, 8 GB RAM) у Docker Compose. Стиль і патерни прив'язано до нефункціональних вимог SRS версії 0.2: Transactional Outbox і Idempotent Consumer узгоджують базу даних із чергою, єдина ACID-транзакція бронювання усуває потребу в Saga, а Circuit Breaker і резервна оцінка за формулою Гаверсина обмежують наслідки збою картографічного сервісу. Компроміси (спільна база даних, одиночні Redis і PostgreSQL, обмежений запас потужності) зафіксовано разом з підставами для перегляду рішень.

Архітектуру описано на рівнях C4 1–3, а для контейнера Optimization Worker подано шлях Inbound → Core → Outbound з інваріантами кожного шару. Поведінку системи специфіковано трьома транзакційними Use Case (побудова розкладу, атомарне бронювання, підтвердження візиту), матрицею з восьми маршрутів, узгодженою з `openapi.yaml`, потоками даних DF-01…DF-04, моделлю даних і трьома алгоритмами критичних вузлів. Контур безпеки подано за OWASP Top 10:2025: Argon2id, JWT ES256 з одноразовим refresh-токеном, двошарова авторизація (403 за роллю, 404 за власністю), DTO із забороною зайвих полів, обмеження частоти, квоти та журнал аудиту.

Інтеграційний аудит і рецензування виявили розбіжності між SRS, контрактом API і алгоритмами та низку відкритих питань: передавання особи користувача від API Gateway до сервісів, відкликання access-токена, ротація ключів підпису, політика стійкості внутрішніх викликів, TLS усередині мережі Docker і відповідність журналу аудиту вимозі видалення персональних даних. Їх унесено до логів AI Insights і до плану оновлення SRS до версії 0.3. Значення, наведені в розділі, є цільовими показниками SRS; їх підтвердження вимірюваннями належить до Розділу 3.
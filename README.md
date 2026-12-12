# Потоковая аналитика IoT-метрик на Go

Итоговый проект НИЯУ МИФИ по дисциплине «Разработка и развертывание высоконагруженного сервиса с ИИ-оптимизацией на Go в Kubernetes». Сервис принимает телеметрию, прогнозирует следующее значение RPS по 50 предыдущим событиям и выявляет отклонения более чем на два стандартных отклонения.

[Отчёт с полными протоколами](docs/report.pdf) · [Презентация](docs/slides.pdf) · [Исходные измерения и снимки](evidence/)

## Развёртывание

Нужны Docker с доступными 2 CPU и 4 ГиБ памяти для узла, Minikube, kubectl, Helm 3 и OpenSSL. Для тестов на хосте нужны Go 1.24+ и Python 3. Сборка образа использует Go 1.25.5.

```sh
git clone https://github.com/agluzhin/iot-flow-hw.git
cd iot-flow-hw
# Необязательно: отдельная конфигурация учебного кластера
export KUBECONFIG="$PWD/.lab/kubeconfig"
mkdir -p .lab
./scripts/deploy.sh
kubectl --context flowlab -n flow get pods,svc,ingress,hpa
```

Сценарий создаёт одноузловой Minikube с Kubernetes 1.34.0, загружает локальный образ и разворачивает Redis через Helm-чарт Bitnami. У Redis одна реплика и отключена запись на диск. Перезапуск Redis начинает новое окно наблюдений. Метрики CPU поставляет Metrics Server. Prometheus собирает прикладные метрики с каждого пода раз в пять секунд. У Grafana доступ на просмотр через локальный проброс порта.

## HTTP API

```sh
kubectl --context flowlab -n ingress-nginx port-forward svc/ingress-nginx-controller 18080:80
# В другом терминале
curl -sS -H 'Host: flow.test' -H 'Content-Type: application/json' \
  -d '{"timestamp":"2026-12-11T12:00:00Z","cpu":41.2,"rps":970}' \
  'http://127.0.0.1:18080/metrics?stream=1'
curl -sS -H 'Host: flow.test' 'http://127.0.0.1:18080/analyze?stream=1'
curl -sS -H 'Host: flow.test' 'http://127.0.0.1:18080/metrics'
```

| Вызов | Результат |
|---|---|
| POST /metrics?stream=0…63 | Прогноз по истории перед принятым событием, число наблюдений, средний CPU, сигма RPS, признак аномалии |
| GET /analyze?stream=0…63 | Сводка текущего окна с учётом последнего события. Параметр cache=off включает расчёт из исходных событий |
| GET /metrics | Счётчики событий, аномалий и попаданий в кэш, гистограмма задержек Prometheus |
| GET /ready | Проверка связи пода с Redis для readiness probe |

Значения CPU принимаются в процентах от 0 до 100, RPS от 0 до 10⁹. Метка времени обязательна в формате RFC 3339. Сервис обрабатывает события в порядке поступления в Redis. Повторный POST добавляет ещё одно наблюдение. Отсутствие истории даёт 404 при чтении сводки. Некорректная запись даёт 400, переполненная очередь или недоступное хранилище — 503.

## Аналитика и согласованность

16 горутин принимают задания через буферизованный канал на 256 элементов в каждой реплике. Lua-скрипт атомарно возвращает предыдущее окно, добавляет запись, обрезает список до 50 элементов, повышает версию и сбрасывает кэш. В [статистическом модуле](stats.go) Go вычисляет среднее и дисперсию по алгоритму Уэлфорда. После 50 наблюдений выполняется строгое сравнение |x − μ| > 2σ. При σ = 0 любое изменение после постоянного окна даёт сигнал. До прогрева флаг ложен.

[Обработчик сводки](main.go) публикует вычисленный ответ в Redis только при совпадении версии окна. Это защищает от записи устаревшей сводки при одновременном POST. Производные ответы имеют TTL 30 секунд. Политика volatile-lru и лимит 64 МБ позволяют вытеснять кэш, сохраняя исходные окна. Число потоков ограничено 64.

## Испытания

```sh
go test -race -v ./...
go vet ./...
mkdir -p .lab
python3 tests/quality.py --output .lab/quality.csv
go build -o .lab/drive ./cmd/drive
# Три команды ниже запускаются в двух терминалах: наблюдатель одновременно с нагрузкой
python3 scripts/observe.py --seconds 635 > .lab/scaling.csv
.lab/drive -rps 500 -seconds 300 > .lab/steady.json
.lab/drive -rps 1100 -seconds 75 > .lab/peak.json
```

Генератор на Go поддерживает 32 соединения и фиксированное расписание отправки. Задержка считается от запланированного момента до полного чтения ответа. Журнал хранит статусы HTTP, перцентили, фактическое время, число успешных ответов по секундам. Генератор обращается к 32 потокам. Тест качества независимо использует поток 63, 50 прогревочных и 2000 размеченных событий. Один и тот же seed даёт воспроизводимую разметку и позволяет сравнить прогноз сервиса с Python statistics.

Для локального запуска без Kubernetes поднимите Redis, задайте REDIS_ADDR и запустите Go. HTTP-сервер слушает порт 8080.

```sh
docker run --rm --name flow-local-redis -p 127.0.0.1:16379:6379 redis:7.4.2-alpine
# В другом терминале
REDIS_ADDR=127.0.0.1:16379 go run .
# В третьем терминале
python3 tests/quality.py --port 8080 --output .lab/quality-local.csv
go run ./cmd/drive -url http://127.0.0.1:8080/metrics -rps 1100 -seconds 30
```

## Мониторинг и профилирование

```sh
# По одному пробросу в отдельном терминале
kubectl --context flowlab -n flow port-forward svc/grafana 13300:3000
kubectl --context flowlab -n flow port-forward svc/mon-prometheus-server 19090:80
kubectl --context flowlab -n flow port-forward svc/mon-alertmanager 19093:9093
kubectl --context flowlab -n flow port-forward deploy/flow 16060:6060
curl -fsS 'http://127.0.0.1:16060/debug/pprof/profile?seconds=25' -o .lab/cpu.pprof
go tool pprof -top .lab/cpu.pprof
```

Дашборды Grafana доступны локально по путям `/d/flow-traffic/view` и `/d/flow-anomaly/view` на порту 13300. Сигнал FlowAnomalyBurst срабатывает, когда сумма приростов счётчиков за минуту превышает пять. Получение проверяется в Alertmanager через `GET /api/v2/alerts`. Внешний канал уведомлений для этого стенда не подключался.

[Панели потока](monitoring/traffic.json) · [Панели аномалий](monitoring/anomaly.json) · [Настройки Prometheus](monitoring/prometheus.yaml) · [Манифесты Go и HPA](deploy/app.yaml)

## Сравнение кэша

Тест запрашивает сводку полностью заполненного потока при отсутствии новых записей в этот поток. Порядок серий — без кэша, с кэшем, с кэшем, без кэша. По четыре клиента и 12 000 запросов в каждой серии. Генератор проверяет равенство тела всех ответов. Для повторения на узле Minikube после теста качества выполните команды ниже. Укажите архитектуру узла в GOARCH.

```sh
arch=$(kubectl --context flowlab get node flowlab -o jsonpath='{.status.nodeInfo.architecture}')
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -o .lab/cachebench ./cmd/cachebench
docker cp .lab/cachebench flowlab:/usr/local/bin/flow-cachebench
ip=$(kubectl --context flowlab -n flow get svc flow -o jsonpath='{.spec.clusterIP}')
docker exec flowlab flow-cachebench -url "http://$ip/analyze?stream=63"
```

Локальный контроль ApacheBench использует тот же поток и порядок серий. В каждой серии выполняется `ab -k -c 4 -n 12000` с адресом `http://127.0.0.1:8080/analyze?stream=63&cache=off` или `cache=on`. Остановить учебный кластер с сохранением профиля можно командой `minikube stop -p flowlab`.

## Зафиксированные результаты

| Сценарий | HTTP 200 | Успешные RPS | p95, мс | p99, мс |
|---|---:|---:|---:|---:|
| Ingress, основной этап, 300 с | 150 000 | 500,0 | 2,057 | 3,515 |
| Ingress, повышенная нагрузка, 75 с | 82 500 | 1100,0 | 1,186 | 2,595 |

В 375 из 375 секунд все запланированные записи получили HTTP 200. Готовые реплики: 2 → 4 на пятиминутном этапе, затем 5 при повышении нагрузки и 2 после её снятия. Эксперимент охватывает один локальный узел и два последовательных режима. Он не измеряет доступность за сутки или месяц. [Основной этап](evidence/cluster-500.json) · [Повышенная нагрузка](evidence/cluster-1100.json) · [Хронология HPA](evidence/scaling.csv)

На 2000 событиях через Ingress доля прогнозов с относительной ошибкой ≤10% составила 98,7%, MAPE — 1,89%. Детектор нашёл 26 из 26 внесённых выбросов и отметил 48 из 1974 обычных событий. При повторном чтении через ClusterIP средняя задержка сократилась с 0,324 до 0,182 мс (43,69%). На хосте ApacheBench дал снижение 18,75%. [Контрольная разметка](evidence/quality-k8s.csv) · [Замеры ClusterIP](evidence/cache-k8s.json) · [Сводка замеров](evidence/cache-summary.txt)

Для дополнительного пятиминутного теста на хосте использовался Locust 2.42.6. Профиль задаёт 50 пользователей по 10 запросов в секунду. После запуска Redis и локального процесса Go команда записывает CSV с клиентскими измерениями.

```sh
python3 -m venv .lab/locust-env
.lab/locust-env/bin/pip install locust==2.42.6
.lab/locust-env/bin/locust -f tests/locustfile.py --headless \
  -H http://127.0.0.1:8080 -u 50 -r 50 -t 301s --reset-stats \
  --csv .lab/locust --csv-full-history --only-summary
```

## Материалы для проверки

| Раздел | Что открыть |
|---|---|
| Go и статистика | [Код расчёта](stats.go), [горутинный обработчик](main.go), [сводка независимой проверки](evidence/quality-k8s.json) |
| Развёртывание | [Ресурсы узла](evidence/infra-terminal.txt), [размер образа в Minikube](evidence/node-image.txt), [проверка YAML сервером](evidence/yaml-check.txt), [поды под нагрузкой](evidence/pods-under-load.txt) |
| Мониторинг и производительность | [Дашборд потока](evidence/traffic.png), [дашборд аномалий](evidence/anomaly.png), [активное оповещение](evidence/alerts.json), [ряды Prometheus](evidence/monitoring-series.json), [профиль CPU](evidence/pprof-top.txt) |

Кластерные замеры выполнены 11 декабря 2026 года. Снимки Grafana показывают исторический интервал этого прогона. Локальный тест Locust выполнен отдельно 12 декабря. [Сводка Locust](evidence/locust_stats.csv) · [История измерений](evidence/locust_stats_history.csv)

Locust завершил 148 850 запросов при 500,11 RPS, без ошибок, p95 — 16 мс. Последний периодический CSV-снимок содержит 148 550 запросов. Полный счётчик напечатан при завершении процесса. [Итоговый журнал Locust](evidence/locust.log)

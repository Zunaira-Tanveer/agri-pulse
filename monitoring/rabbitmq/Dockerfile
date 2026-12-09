# Same RabbitMQ as before, plus its built-in Prometheus plugin (metrics on port 15692)
FROM rabbitmq:3.13-management-alpine
RUN rabbitmq-plugins enable --offline rabbitmq_prometheus

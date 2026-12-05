# SIS #4 container image: the same image runs as API or worker (APP_MODE from the ConfigMap/Deployment).
# Built from classes compiled on the host (./sis4.sh build), so no Maven download happens inside Docker.
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY target/lib/ /app/lib/
COPY target/classes/ /app/classes/
# The JVM sizes its heap from the container memory LIMIT (75 %), not from the laptop's RAM.
# ExitOnOutOfMemoryError: a pod that ran out of memory dies and Kubernetes restarts it, instead of limping on.
# With a CPU limit of 1 core the JVM believes it has ONE processor: one carrier thread for all virtual threads,
# so a single virtual thread pinned in a blocking library call (synchronized + I/O) stalls the whole pod.
# 4 carriers keep the pod responsive; the CPU limit still caps how much CPU it really gets.
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError -Djdk.virtualThreadScheduler.parallelism=4"
EXPOSE 8080 8081
# exec form: java is PID 1 and receives SIGTERM directly -> shutdown hook -> graceful shutdown
ENTRYPOINT ["java", "-cp", "/app/classes:/app/lib/*", "kz.highload.notification.NotificationApplication"]

FROM maven:3.9-eclipse-temurin-21
WORKDIR /app

COPY pom.xml .
RUN mvn -q dependency:go-offline

COPY src ./src
RUN mvn -q clean compile

EXPOSE 8080 5000

ENV MAIN_CLASS=UA_SD.WM_Central.WM_Central
CMD sh -c 'ARGS="${APP_ARGS:-${CENTRAL_PORT:-5000} ${KAFKA_HOST:-kafka.railway.internal} ${KAFKA_PORT:-9092} ${API_FALLBACK_PORT:-8081}}"; exec mvn -q exec:java -Dexec.mainClass="$MAIN_CLASS" -Dexec.args="$ARGS"'
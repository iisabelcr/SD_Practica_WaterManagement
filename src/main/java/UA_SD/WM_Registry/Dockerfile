FROM maven:3.9-eclipse-temurin-21
WORKDIR /app

COPY pom.xml .
RUN mvn -q dependency:go-offline

COPY src ./src
RUN mvn -q clean compile

EXPOSE 8443

ENV MAIN_CLASS=UA_SD.WM_Registry.WM_Registry
CMD sh -c 'mvn -q exec:java -Dexec.mainClass="$MAIN_CLASS" ${APP_ARGS:+-Dexec.args="$APP_ARGS"}'
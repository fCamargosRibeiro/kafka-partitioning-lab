plugins {
    id("partitioninglab.java-conventions")
    id("org.springframework.boot")
    id("io.spring.dependency-management")
}

description = "Consumers dos cenários do experimento, com medição de lag e latência"

dependencies {
    implementation(project(":event-contract"))
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    // Percentis do /experiment/status (spec D9); a mesma versão que o Micrometer já trazia
    implementation("org.hdrhistogram:HdrHistogram:2.2.2")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    compileOnly("org.projectlombok:lombok")
    annotationProcessor("org.projectlombok:lombok")

    // Unitários: sem Spring, só JUnit, Mockito e AssertJ
    testImplementation(testFixtures(project(":event-contract")))
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    // Os buckets do histograma só existem num registry com percentis agregáveis: o SimpleMeterRegistry não os gera
    testImplementation("io.micrometer:micrometer-registry-prometheus")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")

    // Integração: endpoints com slice (@WebMvcTest), sem Kafka
    testIntegrationImplementation("org.springframework.boot:spring-boot-starter-webmvc-test")
    testIntegrationRuntimeOnly("org.junit.platform:junit-platform-launcher")

    // Componente: fluxo ponta a ponta com Kafka no Testcontainers
    testComponentImplementation(testFixtures(project(":event-contract")))
    testComponentImplementation("org.springframework.boot:spring-boot-starter-webmvc-test")
    testComponentImplementation("org.springframework.boot:spring-boot-starter-kafka-test")
    testComponentImplementation("org.springframework.boot:spring-boot-testcontainers")
    testComponentImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testComponentImplementation("org.testcontainers:testcontainers-kafka")
    testComponentRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// Os testes do dashboard (spec lotes-menores R12 e R14) leem o JSON: ele é input das tasks, senão uma mudança só nele
// deixa a task UP-TO-DATE. O caminho vai relativo ao módulo, que é a pasta de trabalho dos testes: um caminho absoluto
// entraria na chave de cache e mudaria com a pasta onde o repositório está
val dashboard = rootProject.file("observability/grafana/dashboards/partitioning-experiment.json")
listOf("test", "testComponent").forEach { name ->
    tasks.named<Test>(name) {
        inputs.file(dashboard).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("dashboard")
        systemProperty("dashboard.path", dashboard.relativeTo(projectDir).invariantSeparatorsPath)
    }
}

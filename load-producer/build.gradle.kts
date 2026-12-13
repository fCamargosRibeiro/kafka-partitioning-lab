plugins {
    id("partitioninglab.java-conventions")
    id("org.springframework.boot")
    id("io.spring.dependency-management")
}

description = "Gerador de carga didático: publica os mesmos eventos em todos os tópicos do experimento, por taxa e duração"

dependencies {
    implementation(project(":event-contract"))
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-jackson")
    compileOnly("org.projectlombok:lombok")
    annotationProcessor("org.projectlombok:lombok")

    testImplementation(testFixtures(project(":event-contract")))
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")

    // Integração: ciclo de vida dos beans num contexto Spring mínimo, sem broker
    testIntegrationImplementation("org.springframework.boot:spring-boot-starter-test")
    testIntegrationRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

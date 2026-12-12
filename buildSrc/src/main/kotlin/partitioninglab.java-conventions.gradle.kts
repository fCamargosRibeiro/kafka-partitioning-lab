// Convenções comuns aos módulos: toolchain, repositórios e as suítes de teste do CODING_STANDARDS.
// Cada módulo declara só as próprias dependências, inclusive as de cada suíte.
plugins {
    java
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
}

// Source sets e tasks Test em vez do jvm-test-suite: as suítes customizadas dele injetam uma versão própria do
// JUnit Jupiter, que vence a do BOM do Spring Boot
val testIntegration = registerTestSuite("testIntegration", "test-integration", runsAfter = tasks.test)
val testComponent = registerTestSuite("testComponent", "test-component", runsAfter = testIntegration)

tasks.check {
    dependsOn(testIntegration, testComponent)
}

// Pasta no padrão do projeto (src/test-integration) e, como na suíte test, o main e as dependências dele no classpath
fun registerTestSuite(name: String, folder: String, runsAfter: TaskProvider<out Task>): TaskProvider<Test> {
    val main = sourceSets.main.get()
    val suite = sourceSets.create(name) {
        java.setSrcDirs(listOf("src/$folder/java"))
        resources.setSrcDirs(listOf("src/$folder/resources"))
        compileClasspath += main.output
        runtimeClasspath += main.output
    }
    configurations.named(suite.implementationConfigurationName) {
        extendsFrom(configurations.implementation.get())
    }
    configurations.named(suite.runtimeOnlyConfigurationName) {
        extendsFrom(configurations.runtimeOnly.get())
    }
    return tasks.register<Test>(name) {
        description = "Roda os testes de src/$folder."
        group = LifecycleBasePlugin.VERIFICATION_GROUP
        testClassesDirs = suite.output.classesDirs
        classpath = suite.runtimeClasspath
        shouldRunAfter(runsAfter)
    }
}

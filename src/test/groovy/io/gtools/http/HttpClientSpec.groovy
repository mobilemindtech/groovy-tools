package io.gtools.http

import groovy.util.logging.Slf4j
import spock.lang.Specification

import static io.gtools.http.HttpClient.doGet
import static io.gtools.http.HttpClient.doGetAsync

//test-app unit:
@Slf4j
class HttpClientSpec extends Specification{


    void "simple http call"() {
        setup:
        given:
            def result = doGet {
                url = "http://tools.mobilemind.com.br/tools-api/mock/user"
            }
        expect:
        result.ok
        (result.value.body.name instanceof  String)
    }

    void "simple http call async"() {
        setup:
        given:
        def result = doGetAsync {
            url = "http://tools.mobilemind.com.br/tools-api/mock/user"
        }.get()
        expect:
        result.body.name instanceof  String
    }

    void "requisição sem corpo vai vazia, e não com o texto null"() {
        given:
        def recebidos = []
        def servidor = com.sun.net.httpserver.HttpServer.create(new InetSocketAddress('127.0.0.1', 0), 0)
        servidor.createContext('/') { troca ->
            recebidos << troca.requestBody.text
            troca.sendResponseHeaders(200, 2)
            troca.responseBody.withCloseable { it.write('{}'.bytes) }
        }
        servidor.start()
        def endereco = "http://127.0.0.1:${servidor.address.port}/"

        when:
        HttpClient.doPost { url = endereco }
        HttpClient.doPut { url = endereco }
        HttpClient.doPost { url = endereco; body = [a: 1] }

        then:
        recebidos == ['', '', '{"a":1}']

        cleanup:
        servidor.stop(0)
    }
}

package io.gtools.sql

import groovy.util.logging.Slf4j
import spock.lang.Specification

import static io.gtools.sql.QueryDSL.sql



//test-app unit: com.sql.dsl.*
@Slf4j
class SqlDSLSpec extends Specification{

    void "test sql dsl"() {

        setup:
        given:
        def dsl = sql {
            select 'id', 'name', 'e.id', col('id', 'codigo'), sum("x", "count")
            from 'person', 'p'
            join 'employ', 'e', on('p.id', 'e.id')
            where 'id', eq(1), {
                eq 'e.id', 7
                and {
                    eq 'name', 'ricardo'
                    or 'id', '1'
                }
                or {
                    eq 'id', 5
                    and 'id', eq(6)
                }
                exists {
                    select 'id'
                    from 'customer'
                    where {
                        eq 'id', col('p.id')
                    }
                }
            }
            groupBy "p.id"
            having count('id'), gt(0)
            orderBy "id"
            limit 1
            offset 1
        }

        expect:
        dsl.compile().sql instanceof String
    }

    void "blocos aninhados ficam na consulta em que foram escritos"() {
        given:
        def dsl = sql {
            select(col('c.id', 'id'))
            from 'cliente', 'c'
            join 'instrutor', 'i', {
                eq 'i.tenant_id', col('c.tenant_id')
                eq 'i.copia', true
            }
            where {
                eq 'c.ativo', 1
                and {
                    isEq 'c.freq', null
                    or 'c.freq', lt(2)
                }
                exists {
                    select '*'
                    from 'cliente_plano', 'cp'
                    where {
                        eq 'cp.cliente_id', col('c.id')
                        eq 'cp.ativo', 3
                    }
                }
                inList 'c.plano_id', {
                    select 'id'
                    from 'plano', 'p'
                    where 'p.tipo', 4
                }
            }
            groupBy 'c.id'
            having raw('total'), between(5, 6)
        }

        when:
        def query = dsl.compile()

        then:
        query.sql.replaceAll(/\s+/, ' ').trim() == 'SELECT c.id id FROM cliente c ' +
            'LEFT JOIN instrutor i ON i.tenant_id = c.tenant_id AND i.copia = ? ' +
            'WHERE c.ativo = ? AND (c.freq IS ? OR c.freq < ? ) ' +
            'AND EXISTS (SELECT cp.* FROM cliente_plano cp WHERE cp.cliente_id = c.id AND cp.ativo = ? ) ' +
            'AND c.plano_id IN (SELECT p.id FROM plano p WHERE p.tipo = ? ) ' +
            'GROUP BY c.id HAVING total BETWEEN ? AND ?'
        query.args == [true, 1, null, 2, 3, 4, 5, 6]
    }
}

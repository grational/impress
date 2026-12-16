package it.grational.storage.dynamodb

// imports {{{
import groovy.util.logging.Slf4j
import groovy.transform.ToString
import groovy.transform.CompileStatic
import it.grational.storage.DbMapper
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
// }}}

@Slf4j
@CompileStatic
@ToString (
	includeNames=true,
	includePackage=false,
	includeFields=true,
	includes=['v']
)
abstract class Dynable
	implements DynamoStorable {
	protected Integer v = 0

	protected Dynable() {}

	protected Dynable (
		Map<String, Object> builder
	) {
		log.debug('Dynable constructor: {}', builder)
		loadVersion(builder)
	}

	protected void loadVersion (
		Map<String, Object> builder
	) {
		if ( builder?.containsKey('v') ) {
			v = builder.get('v') as Integer
		}
	}

	@Override
	final DynamoDbMapper impress (
		DynamoDbMapper mapper,
		boolean versioned = true
	) {
		return (DynamoDbMapper) inpress((DynamoMapper) mapper).withVersion('v', v, versioned)
	}

	protected abstract DbMapper<AttributeValue,Object> inpress (
		DynamoMapper mapper
	)
}

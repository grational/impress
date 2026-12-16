package it.grational.storage.dynamodb

import java.util.concurrent.CompletableFuture

import static java.util.concurrent.TimeUnit.SECONDS

/** Run DynamoDB Local on Java 17 even when testing the library on Java 8 or 11. */
class LocalEndpoint {
	static final URI uri = start()

	private static URI start() {
		def process = new ProcessBuilder(
			System.getProperty('impress.server.java'), '-Xmx256m',
			'-cp', System.getProperty('impress.server.classpath'), 'LocalDatabase'
		).redirectError(ProcessBuilder.Redirect.INHERIT).start()
		Runtime.runtime.addShutdownHook(new Thread({
			process.outputStream.close()
			if (!process.waitFor(5, SECONDS))
				process.destroyForcibly()
		} as Runnable))
		def address = CompletableFuture.supplyAsync {
			process.inputStream.newReader('UTF-8').readLine()
		}.get(30, SECONDS)
		if (!(address ==~ /http:\/\/127\.0\.0\.1:[0-9]+/))
			throw new IllegalStateException("DynamoDB Local failed to start: $address")
		return URI.create(address)
	}
}

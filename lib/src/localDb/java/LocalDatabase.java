import java.io.PrintStream;
import java.net.InetSocketAddress;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import software.amazon.dynamodb.services.local.server.LocalDynamoDBRequestHandler;
import software.amazon.dynamodb.services.local.server.LocalDynamoDBServerHandler;

/** One loopback-only, in-memory DynamoDB instance per integration test worker. */
public final class LocalDatabase {
	public static void main(String[] args) throws Exception {
		PrintStream ready = System.out;
		System.setOut(System.err);
		var database = new LocalDynamoDBRequestHandler(0, true, null, true, false);
		var server = new Server(new InetSocketAddress("127.0.0.1", 0));
		server.setHandler(new LocalDynamoDBServerHandler(database, null));
		try {
			server.start();
			var connector = (ServerConnector) server.getConnectors()[0];
			ready.println("http://127.0.0.1:" + connector.getLocalPort());
			System.in.read();
		} finally {
			server.stop();
			database.shutdown();
		}
	}
}

package it.grational.storage;

/** A domain object that can be compiled without any database library. */
public final class Folder implements Storable {
	private final String id;
	private final int revision;
	private final Storable owner;
	private final Iterable<? extends Storable> entries;

	public Folder(String id, int revision, Storable owner, Iterable<? extends Storable> entries) {
		this.id = id;
		this.revision = revision;
		this.owner = owner;
		this.entries = entries;
	}

	@Override
	public <S, B> DbMapper<S, B> impress(DbMapper<S, B> mapper, boolean versioned) {
		return mapper.with("id", id)
			.withVersion("revision", revision, versioned)
			.withItem("owner", owner, versioned)
			.withItems("entries", versioned, entries);
	}
}

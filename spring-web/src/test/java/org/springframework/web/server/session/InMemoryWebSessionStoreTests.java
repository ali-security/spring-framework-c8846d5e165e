/*
 * Copyright 2002-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.springframework.web.server.session;

import java.lang.reflect.Field;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import org.springframework.beans.DirectFieldAccessor;
import org.springframework.util.ReflectionUtils;
import org.springframework.web.server.WebSession;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

/**
 * Unit tests for {@link InMemoryWebSessionStore}.
 * @author Rob Winch
 */
public class InMemoryWebSessionStoreTests {

	private InMemoryWebSessionStore store = new InMemoryWebSessionStore();


	@Test
	public void startsSessionExplicitly() {
		WebSession session = this.store.createWebSession().block();
		assertThat(session).isNotNull();
		session.start();
		assertThat(session.isStarted()).isTrue();
	}

	@Test
	public void startsSessionImplicitly() {
		WebSession session = this.store.createWebSession().block();
		assertThat(session).isNotNull();
		session.start();
		session.getAttributes().put("foo", "bar");
		assertThat(session.isStarted()).isTrue();
	}

	@Test // gh-24027, gh-26958
	public void createSessionDoesNotBlock() {
		this.store.createWebSession()
				.doOnNext(session -> assertThat(Schedulers.isInNonBlockingThread()).isTrue())
				.block();
	}

	@Test
	public void retrieveExpiredSession() {
		WebSession session = this.store.createWebSession().block();
		assertThat(session).isNotNull();
		session.getAttributes().put("foo", "bar");
		session.save().block();

		String id = session.getId();
		WebSession retrieved = this.store.retrieveSession(id).block();
		assertThat(retrieved).isNotNull();
		assertThat(retrieved).isSameAs(session);

		// Fast-forward 31 minutes
		this.store.setClock(Clock.offset(this.store.getClock(), Duration.ofMinutes(31)));
		WebSession retrievedAgain = this.store.retrieveSession(id).block();
		assertThat(retrievedAgain).isNull();
	}

	@Test
	public void lastAccessTimeIsUpdatedOnRetrieve() {
		WebSession session1 = this.store.createWebSession().block();
		assertThat(session1).isNotNull();
		String id = session1.getId();
		Instant time1 = session1.getLastAccessTime();
		session1.start();
		session1.save().block();

		// Fast-forward a few seconds
		this.store.setClock(Clock.offset(this.store.getClock(), Duration.ofSeconds(5)));

		WebSession session2 = this.store.retrieveSession(id).block();
		assertThat(session2).isNotNull();
		assertThat(session2).isSameAs(session1);
		Instant time2 = session2.getLastAccessTime();
		assertThat(time1.isBefore(time2)).isTrue();
	}

	@Test // SPR-17051
	public void sessionInvalidatedBeforeSave() {
		// Request 1 creates session
		WebSession session1 = this.store.createWebSession().block();
		assertThat(session1).isNotNull();
		String id = session1.getId();
		session1.start();
		session1.save().block();

		// Request 2 retrieves session
		WebSession session2 = this.store.retrieveSession(id).block();
		assertThat(session2).isNotNull();
		assertThat(session2).isSameAs(session1);

		// Request 3 retrieves and invalidates
		WebSession session3 = this.store.retrieveSession(id).block();
		assertThat(session3).isNotNull();
		assertThat(session3).isSameAs(session1);
		session3.invalidate().block();

		// Request 2 saves session after invalidated
		session2.save().block();

		// Session should not be present
		WebSession session4 = this.store.retrieveSession(id).block();
		assertThat(session4).isNull();
	}

	@Test
	public void expirationCheckPeriod() {

		DirectFieldAccessor accessor = new DirectFieldAccessor(this.store);
		Map<?,?> sessions = (Map<?, ?>) accessor.getPropertyValue("sessions");
		assertThat(sessions).isNotNull();

		// Create 100 sessions
		IntStream.range(0, 100).forEach(i -> insertSession());
		assertThat(sessions).hasSize(100);

		// Force a new clock (31 min later), don't use setter which would clean expired sessions
		accessor.setPropertyValue("clock", Clock.offset(this.store.getClock(), Duration.ofMinutes(31)));
		assertThat(sessions).hasSize(100);

		// Create 1 more which forces a time-based check (clock moved forward)
		insertSession();
		assertThat(sessions).hasSize(1);
	}

	@Test
	public void maxSessions() {

		IntStream.range(0, 10000).forEach(i -> insertSession());
		assertThatIllegalStateException().isThrownBy(
				this::insertSession)
			.withMessage("Max sessions limit reached: 10000");
	}

	@Test
	public void changeSessionIdRemovesOldId() {
		WebSession session = insertSession();
		String oldId = session.getId();

		session.changeSessionId().block();

		String newId = session.getId();
		assertThat(newId).isNotEqualTo(oldId);
		assertThat(this.store.getSessions()).containsOnlyKeys(newId);
		assertThat(this.store.retrieveSession(oldId).block()).isNull();
		assertThat(this.store.retrieveSession(newId).block()).isSameAs(session);

		// A request that still holds the session saves it after the id change
		session.save().block();
		assertThat(this.store.getSessions()).containsOnlyKeys(newId);
		assertThat(this.store.retrieveSession(oldId).block()).isNull();
	}

	@Test
	public void saveAfterInvalidateWithAttributes() {
		WebSession session = insertSession();
		String id = session.getId();

		session.invalidate().block();
		session.getAttributes().put("foo", "bar");

		assertThatIllegalStateException().isThrownBy(() -> session.save().block())
				.withMessage("Session was invalidated");
		assertThat(this.store.getSessions()).isEmpty();
		assertThat(this.store.retrieveSession(id).block()).isNull();
	}

	@Test
	public void changeSessionIdConcurrentWithSaveOfStoredSession() throws Exception {
		// Session known to the store under its current id (e.g. a planted session id)
		WebSession session = insertSession();
		assertChangeSessionIdConcurrentWithSaveKeepsOnlyNewId(session);
	}

	@Test
	public void changeSessionIdConcurrentWithFirstSave() throws Exception {
		WebSession session = this.store.createWebSession().block();
		assertThat(session).isNotNull();
		session.start();
		assertChangeSessionIdConcurrentWithSaveKeepsOnlyNewId(session);
	}

	/**
	 * Request 1 saves the session and is paused right where it registers the
	 * session under the id it has read, while request 2 (e.g. a login) rotates
	 * the session id. Once both complete, the old session id must no longer
	 * resolve to the session, or it could be used for session fixation.
	 */
	private void assertChangeSessionIdConcurrentWithSaveKeepsOnlyNewId(WebSession session) throws Exception {
		String oldId = session.getId();
		InsertTrappingMap sessions = replaceSessionsMap();

		AtomicReference<Throwable> saveError = new AtomicReference<>();
		CountDownLatch saveInProgress = new CountDownLatch(1);
		Thread request1 = new Thread(() -> {
			try {
				session.save().block();
			}
			catch (Throwable ex) {
				saveError.set(ex);
			}
			finally {
				saveInProgress.countDown();
			}
		});
		sessions.pauseInsertsFrom(request1, saveInProgress);
		request1.start();
		assertThat(saveInProgress.await(5, TimeUnit.SECONDS)).isTrue();

		CompletableFuture<Void> request2 = CompletableFuture.runAsync(() -> session.changeSessionId().block());
		try {
			request2.get(500, TimeUnit.MILLISECONDS);
		}
		catch (TimeoutException ex) {
			// changeSessionId is expected to wait for the in-flight save
		}

		sessions.resumeInserts();
		request1.join(5000);
		assertThat(request1.isAlive()).isFalse();
		request2.get(5, TimeUnit.SECONDS);
		assertThat(saveError.get()).isNull();

		String newId = session.getId();
		assertThat(newId).isNotEqualTo(oldId);
		assertThat(this.store.getSessions()).containsOnlyKeys(newId);
		assertThat(this.store.retrieveSession(oldId).block()).isNull();
		assertThat(this.store.retrieveSession(newId).block()).isSameAs(session);
	}

	@SuppressWarnings("unchecked")
	private InsertTrappingMap replaceSessionsMap() {
		Field field = ReflectionUtils.findField(InMemoryWebSessionStore.class, "sessions");
		assertThat(field).isNotNull();
		ReflectionUtils.makeAccessible(field);
		Map<String, Object> current = (Map<String, Object>) ReflectionUtils.getField(field, this.store);
		assertThat(current).isNotNull();
		InsertTrappingMap sessions = new InsertTrappingMap(current);
		ReflectionUtils.setField(field, this.store, sessions);
		return sessions;
	}

	private WebSession insertSession() {
		WebSession session = this.store.createWebSession().block();
		assertThat(session).isNotNull();
		session.start();
		session.save().block();
		return session;
	}


	/**
	 * Session map that pauses the first insert performed by a given thread.
	 */
	@SuppressWarnings("serial")
	private static class InsertTrappingMap extends ConcurrentHashMap<String, Object> {

		private final CountDownLatch resume = new CountDownLatch(1);

		private volatile Thread pausedThread;

		private volatile CountDownLatch paused;

		InsertTrappingMap(Map<String, Object> sessions) {
			super(sessions);
		}

		void pauseInsertsFrom(Thread thread, CountDownLatch paused) {
			this.paused = paused;
			this.pausedThread = thread;
		}

		void resumeInserts() {
			this.resume.countDown();
		}

		@Override
		public Object put(String key, Object value) {
			pauseIfNecessary();
			return super.put(key, value);
		}

		@Override
		public Object putIfAbsent(String key, Object value) {
			pauseIfNecessary();
			return super.putIfAbsent(key, value);
		}

		private void pauseIfNecessary() {
			if (Thread.currentThread() == this.pausedThread) {
				this.pausedThread = null;
				this.paused.countDown();
				try {
					this.resume.await(5, TimeUnit.SECONDS);
				}
				catch (InterruptedException ex) {
					Thread.currentThread().interrupt();
				}
			}
		}
	}

}

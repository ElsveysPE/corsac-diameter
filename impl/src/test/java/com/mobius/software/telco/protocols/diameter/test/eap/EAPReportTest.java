package com.mobius.software.telco.protocols.diameter.test.eap;
/*
 * Mobius Software LTD
 * Copyright 2019 - 2023, Mobius Software LTD and individual contributors
 * by the @authors tag.
 *
 * This program is free software: you can redistribute it and/or modify
 * under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation; either version 3 of
 * the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>
 */

import static org.junit.Assert.assertEquals;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.Test;

import com.mobius.software.common.dal.timers.RunnableTimer;
import com.mobius.software.telco.protocols.diameter.ApplicationIDs;
import com.mobius.software.telco.protocols.diameter.AsyncCallback;
import com.mobius.software.telco.protocols.diameter.DiameterSession;
import com.mobius.software.telco.protocols.diameter.NetworkListener;
import com.mobius.software.telco.protocols.diameter.PeerStateEnum;
import com.mobius.software.telco.protocols.diameter.ResultCodes;
import com.mobius.software.telco.protocols.diameter.app.ClientAuthSession;
import com.mobius.software.telco.protocols.diameter.app.ServerAuthSession;
import com.mobius.software.telco.protocols.diameter.app.SessionStateEnum;
import com.mobius.software.telco.protocols.diameter.app.eap.ClientListener;
import com.mobius.software.telco.protocols.diameter.app.eap.EAPAuthClientSession;
import com.mobius.software.telco.protocols.diameter.app.eap.ServerListener;
import com.mobius.software.telco.protocols.diameter.commands.DiameterMessage;
import com.mobius.software.telco.protocols.diameter.commands.DiameterRequest;
import com.mobius.software.telco.protocols.diameter.commands.commons.AbortSessionAnswer;
import com.mobius.software.telco.protocols.diameter.commands.commons.AbortSessionRequest;
import com.mobius.software.telco.protocols.diameter.commands.commons.ReAuthAnswer;
import com.mobius.software.telco.protocols.diameter.commands.commons.ReAuthRequest;
import com.mobius.software.telco.protocols.diameter.commands.commons.SessionTerminationAnswer;
import com.mobius.software.telco.protocols.diameter.commands.commons.SessionTerminationRequest;
import com.mobius.software.telco.protocols.diameter.commands.eap.EAPAnswer;
import com.mobius.software.telco.protocols.diameter.commands.eap.EAPRequest;
import com.mobius.software.telco.protocols.diameter.exceptions.DiameterException;
import com.mobius.software.telco.protocols.diameter.impl.app.eap.EAPProviderImpl;
import com.mobius.software.telco.protocols.diameter.primitives.common.AuthRequestTypeEnum;
import com.mobius.software.telco.protocols.diameter.primitives.common.TerminationCauseEnum;

import io.netty.buffer.Unpooled;

/**
 * EAP STR/ASR over TCP
 * Header Application-ID equals Auth-Application-Id: 5 for EAP.
 */
public class EAPReportTest extends NetworkTestBase
{
	protected static final String localListenerID = "1";
	private static final Logger logger = LogManager.getLogger(EAPReportTest.class);
	
	private ConcurrentHashMap<String, AtomicLong> messagesReceived = new ConcurrentHashMap<String, AtomicLong>();
	private ConcurrentHashMap<String, AtomicLong> requestsReceived = new ConcurrentHashMap<String, AtomicLong>();
	private ConcurrentHashMap<String, AtomicLong> answersReceived = new ConcurrentHashMap<String, AtomicLong>();
	private AtomicLong sendErrors = new AtomicLong(0L);
	private AtomicLong timeoutsReceived = new AtomicLong(0L);
	
	/**  STR, realm only: STR and one STA 2001 on the wire, header 5. */
	@Test
	public void testSessionTermination() throws Exception
	{
		super.setupRemote();
		super.setupLocal();
		
		try
		{
			Thread.sleep(reconnectTimeout * 2);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		assertEquals(localStack.getNetworkManager().getLink(localLinkID).getPeerState(),PeerStateEnum.OPEN);
		
		setupListeners(false);
		
		EAPAuthClientSession session = openSession();
		assertEquals(session.getSessionState(),SessionStateEnum.OPEN);
		
		EAPProviderImpl provider = (EAPProviderImpl)localStack.getProvider(Long.valueOf(ApplicationIDs.EAP), Package.getPackage("com.mobius.software.telco.protocols.diameter.commands.eap"));
		SessionTerminationRequest request = provider.getMessageFactory().createSessionTerminationRequest(localHost, remoteRealm, null, remoteRealm, session.getID(), TerminationCauseEnum.DIAMETER_LOGOUT);
		session.sendSessionTerminationRequest(request, new AsyncCallback()
		{
			@Override
			public void onSuccess()
			{
			}
			
			@Override
			public void onError(DiameterException ex)
			{
				sendErrors.incrementAndGet();
			}
		});
		
		try
		{
			Thread.sleep(responseTimeout);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		super.stopRemote();
		super.stopLocal();
		
		try
		{
			Thread.sleep(responseTimeout);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		assertReceived(2, 1, 0);
		assertServed(1, 1, 0);
	}
	
	/** ASR from the server: ASR and one ASA 2001 on the wire, header 5. */
	@Test
	public void testAbortSession() throws Exception
	{
		super.setupRemote();
		super.setupLocal();
		
		try
		{
			Thread.sleep(reconnectTimeout * 2);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		assertEquals(localStack.getNetworkManager().getLink(localLinkID).getPeerState(),PeerStateEnum.OPEN);
		
		setupListeners(true);
		
		openSession();
		
		try
		{
			Thread.sleep(responseTimeout * 5);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		super.stopRemote();
		super.stopLocal();
		
		try
		{
			Thread.sleep(responseTimeout);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		assertReceived(2, 1, 1);
		assertServed(1, 0, 1);
	}
	
	/** STR for a session the server never opened: exactly one 5002. */
	@Test
	public void testSessionTerminationUnknownSession() throws Exception
	{
		super.setupRemote();
		super.setupLocal();
		
		try
		{
			Thread.sleep(reconnectTimeout * 2);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		assertEquals(localStack.getNetworkManager().getLink(localLinkID).getPeerState(),PeerStateEnum.OPEN);
		
		setupListeners(false);
		
		EAPProviderImpl provider = (EAPProviderImpl)localStack.getProvider(Long.valueOf(ApplicationIDs.EAP), Package.getPackage("com.mobius.software.telco.protocols.diameter.commands.eap"));
		// a Session-Id the server has never seen
		SessionTerminationRequest request = provider.getMessageFactory().createSessionTerminationRequest(localHost, remoteRealm, null, remoteRealm, localStack.generateNewSessionID(), TerminationCauseEnum.DIAMETER_LOGOUT);
		localStack.getNetworkManager().getLink(localLinkID).sendMessage(request, new AsyncCallback()
		{
			@Override
			public void onSuccess()
			{
			}
			
			@Override
			public void onError(DiameterException ex)
			{
				sendErrors.incrementAndGet();
			}
		});
		
		try
		{
			Thread.sleep(responseTimeout);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		super.stopRemote();
		super.stopLocal();
		
		try
		{
			Thread.sleep(responseTimeout);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		assertReceived(0, 1, 0);
		assertEquals(counter(messagesReceived, "STA 5002").get(), 1L);
		assertServed(0, 0, 0);
	}
	
	/** EAP listeners: the server opens sessions, answers STRs and may abort, the local stack answers ASRs */
	private void setupListeners(final boolean abortSession)
	{
		serverStack.getNetworkManager().addNetworkListener(localListenerID, new NetworkListener()
		{
			@Override
			public void onMessage(DiameterMessage message, String linkID, AsyncCallback callback)
			{
				if(message instanceof EAPRequest)
					counter(messagesReceived, "DER").incrementAndGet();
				else if(message instanceof SessionTerminationRequest)
					counter(messagesReceived, "STR").incrementAndGet();
				else if(message instanceof AbortSessionAnswer)
					counter(messagesReceived, "ASA").incrementAndGet();
			}
		});
		
		localStack.getNetworkManager().addNetworkListener(localListenerID, new NetworkListener()
		{
			@Override
			public void onMessage(DiameterMessage message, String linkID, AsyncCallback callback)
			{
				if(message instanceof EAPAnswer)
					counter(messagesReceived, "DEA").incrementAndGet();
				else if(message instanceof SessionTerminationAnswer)
				{
					counter(messagesReceived, "STA").incrementAndGet();
					if(((SessionTerminationAnswer)message).getResultCode()!=null && ((SessionTerminationAnswer)message).getResultCode()==ResultCodes.DIAMETER_UNKNOWN_SESSION_ID)
						counter(messagesReceived, "STA 5002").incrementAndGet();
				}
				else if(message instanceof AbortSessionRequest)
					counter(messagesReceived, "ASR").incrementAndGet();
			}
		});
		
		final EAPProviderImpl serverProvider = (EAPProviderImpl)serverStack.getProvider(Long.valueOf(ApplicationIDs.EAP), Package.getPackage("com.mobius.software.telco.protocols.diameter.commands.eap"));
		serverProvider.setServerListener(generator.generateID(), new ServerListener()
		{
			@Override
			public void onTimeout(DiameterRequest request, DiameterSession session)
			{
				timeoutsReceived.incrementAndGet();
			}
			
			@Override
			public void onIdleTimeout(DiameterSession session)
			{
				timeoutsReceived.incrementAndGet();
			}
			
			@Override
			public void onInitialRequest(EAPRequest request, ServerAuthSession<EAPAnswer, ReAuthRequest, AbortSessionRequest, SessionTerminationAnswer> session, String linkID, AsyncCallback callback)
			{
				byte[] data=new byte[] { 0x01,0x02,0x03,0x04,0x05};
				try
				{
					EAPAnswer answer;
					// first round answers 1001, second one 2001
					if(counter(requestsReceived, "DER").incrementAndGet()==1)
					{
						answer = serverProvider.getMessageFactory().createEAPAnswer(server1Host, remoteRealm, request.getHopByHopIdentifier(), request.getEndToEndIdentifier(), ResultCodes.DIAMETER_MULTI_ROUND_AUTH, request.getSessionId(), AuthRequestTypeEnum.AUTHORIZE_AUTHENTICATE);
						answer.setEAPPayload(Unpooled.wrappedBuffer(data));
					}
					else
					{
						answer = serverProvider.getMessageFactory().createEAPAnswer(server1Host, remoteRealm, request.getHopByHopIdentifier(), request.getEndToEndIdentifier(), ResultCodes.DIAMETER_SUCCESS, request.getSessionId(), AuthRequestTypeEnum.AUTHORIZE_AUTHENTICATE);
						answer.setEAPPayload(Unpooled.wrappedBuffer(data));
					}
					
					session.sendInitialAnswer(answer, new AsyncCallback()
					{
						@Override
						public void onSuccess()
						{
						}
						
						@Override
						public void onError(DiameterException ex)
						{
							logger.error("EAP server: could not send DEA:" + ex.getMessage(), ex);
						}
					});
				}
				catch(DiameterException ex)
				{
					logger.error("EAP server: could not create DEA:" + ex.getMessage(), ex);
				}
				
				if(abortSession && counter(requestsReceived, "DER").get()==2)
				{
					Long startTime = System.currentTimeMillis();
					getWorkerPool().addTimer(new RunnableTimer(new Runnable()
					{
						@Override
						public void run()
						{
							try
							{
								AbortSessionRequest abortRequest = serverProvider.getMessageFactory().createAbortSessionRequest(server1Host, remoteRealm, localHost, remoteRealm, session.getID());
								session.sendAbortSessionRequest(abortRequest, new AsyncCallback()
								{
									@Override
									public void onSuccess()
									{
									}
									
									@Override
									public void onError(DiameterException ex)
									{
										sendErrors.incrementAndGet();
									}
								});
							}
							catch(DiameterException ex)
							{
								logger.error("EAP server: could not create ASR:" + ex.getMessage(), ex);
							}
						}
					}, startTime + 1000, session.getID(), "EAPReportTestOutgoingAbortSessionRequestTask"));
				}
			}
			
			@Override
			public void onReauthAnswer(ReAuthAnswer answer, ServerAuthSession<EAPAnswer, ReAuthRequest, AbortSessionRequest, SessionTerminationAnswer> session, String linkID, AsyncCallback callback)
			{
			}
			
			@Override
			public void onSessionTerminationRequest(SessionTerminationRequest request, ServerAuthSession<EAPAnswer, ReAuthRequest, AbortSessionRequest, SessionTerminationAnswer> session, String linkID, AsyncCallback callback)
			{
				counter(requestsReceived, "STR").incrementAndGet();
				try
				{
					SessionTerminationAnswer answer = serverProvider.getMessageFactory().createSessionTerminationAnswer(server1Host, remoteRealm, request.getHopByHopIdentifier(), request.getEndToEndIdentifier(), ResultCodes.DIAMETER_SUCCESS, request.getSessionId());
					session.sendSessionTerminationAnswer(answer, new AsyncCallback()
					{
						@Override
						public void onSuccess()
						{
						}
						
						@Override
						public void onError(DiameterException ex)
						{
							logger.error("EAP server: could not send STA:" + ex.getMessage(), ex);
						}
					});
				}
				catch(DiameterException ex)
				{
					logger.error("EAP server: could not create STA:" + ex.getMessage(), ex);
				}
			}
			
			@Override
			public void onAbortSessionAnswer(AbortSessionAnswer answer, ServerAuthSession<EAPAnswer, ReAuthRequest, AbortSessionRequest, SessionTerminationAnswer> session, String linkID, AsyncCallback callback)
			{
				if(answer.getResultCode()!=null && answer.getResultCode()==ResultCodes.DIAMETER_SUCCESS)
					counter(answersReceived, "ASA").incrementAndGet();
			}
		});
		
		final EAPProviderImpl provider = (EAPProviderImpl)localStack.getProvider(Long.valueOf(ApplicationIDs.EAP), Package.getPackage("com.mobius.software.telco.protocols.diameter.commands.eap"));
		provider.setClientListener(generator.generateID(), new ClientListener()
		{
			@Override
			public void onTimeout(DiameterRequest request, DiameterSession session)
			{
				timeoutsReceived.incrementAndGet();
			}
			
			@Override
			public void onIdleTimeout(DiameterSession session)
			{
				timeoutsReceived.incrementAndGet();
			}
			
			@Override
			public void onInitialAnswer(EAPAnswer answer, ClientAuthSession<EAPRequest, ReAuthAnswer, AbortSessionAnswer, SessionTerminationRequest> session, String linkID, AsyncCallback callback)
			{
				if(answer.getResultCode()!=null && answer.getResultCode()==ResultCodes.DIAMETER_SUCCESS)
					counter(answersReceived, "DEA").incrementAndGet();
			}
			
			@Override
			public void onReauthRequest(ReAuthRequest request, ClientAuthSession<EAPRequest, ReAuthAnswer, AbortSessionAnswer, SessionTerminationRequest> session, String linkID, AsyncCallback callback)
			{
			}
			
			@Override
			public void onSessionTerminationAnswer(SessionTerminationAnswer answer, ClientAuthSession<EAPRequest, ReAuthAnswer, AbortSessionAnswer, SessionTerminationRequest> session, String linkID, AsyncCallback callback)
			{
				if(answer.getResultCode()!=null && answer.getResultCode()==ResultCodes.DIAMETER_SUCCESS)
					counter(answersReceived, "STA").incrementAndGet();
			}
			
			@Override
			public void onAbortSessionRequest(AbortSessionRequest request, ClientAuthSession<EAPRequest, ReAuthAnswer, AbortSessionAnswer, SessionTerminationRequest> session, String linkID, AsyncCallback callback)
			{
				counter(requestsReceived, "ASR").incrementAndGet();
				try
				{
					AbortSessionAnswer answer = provider.getMessageFactory().createAbortSessionAnswer(localHost, remoteRealm, request.getHopByHopIdentifier(), request.getEndToEndIdentifier(), ResultCodes.DIAMETER_SUCCESS, request.getSessionId());
					session.sendAbortSessionAnswer(answer, new AsyncCallback()
					{
						@Override
						public void onSuccess()
						{
						}
						
						@Override
						public void onError(DiameterException ex)
						{
							logger.error("EAP local: could not send ASA:" + ex.getMessage(), ex);
						}
					});
				}
				catch(DiameterException ex)
				{
					logger.error("EAP local: could not create ASA:" + ex.getMessage(), ex);
				}
				
				// the client complies: ASA 2001, then STR (RFC 6733 8.1)
				try
				{
					SessionTerminationRequest terminationRequest = provider.getMessageFactory().createSessionTerminationRequest(localHost, remoteRealm, null, remoteRealm, request.getSessionId(), TerminationCauseEnum.DIAMETER_ADMINISTRATIVE);
					session.sendSessionTerminationRequest(terminationRequest, new AsyncCallback()
					{
						@Override
						public void onSuccess()
						{
						}
						
						@Override
						public void onError(DiameterException ex)
						{
							sendErrors.incrementAndGet();
						}
					});
				}
				catch(DiameterException ex)
				{
					logger.error("EAP local: could not create STR:" + ex.getMessage(), ex);
				}
			}
		});
	}
	
	/** two DER rounds: DEA 1001, then DEA 2001 */
	private EAPAuthClientSession openSession() throws Exception
	{
		EAPProviderImpl provider = (EAPProviderImpl)localStack.getProvider(Long.valueOf(ApplicationIDs.EAP), Package.getPackage("com.mobius.software.telco.protocols.diameter.commands.eap"));
		byte[] data=new byte[] { 0x01,0x02,0x03,0x04,0x05};
		EAPRequest request = provider.getMessageFactory().createEAPRequest(localHost, remoteRealm, null, remoteRealm, AuthRequestTypeEnum.AUTHORIZE_AUTHENTICATE, Unpooled.wrappedBuffer(data));
		EAPAuthClientSession session = (EAPAuthClientSession)provider.getSessionFactory().createClientSession(request);
		session.sendInitialRequest(request, new AsyncCallback()
		{
			@Override
			public void onSuccess()
			{
			}
			
			@Override
			public void onError(DiameterException ex)
			{
				sendErrors.incrementAndGet();
			}
		});
		
		try
		{
			Thread.sleep(responseTimeout);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		request = provider.getMessageFactory().createEAPRequest(localHost, remoteRealm, null, remoteRealm, AuthRequestTypeEnum.AUTHORIZE_AUTHENTICATE, Unpooled.wrappedBuffer(data));
		request.setSessionId(session.getID());
		session.sendInitialRequest(request, new AsyncCallback()
		{
			@Override
			public void onSuccess()
			{
			}
			
			@Override
			public void onError(DiameterException ex)
			{
				sendErrors.incrementAndGet();
			}
		});
		
		try
		{
			Thread.sleep(responseTimeout);
		}
		catch(InterruptedException ex)
		{
			
		}
		
		return session;
	}
	
	/** messages on the links: one answer for each request */
	private void assertReceived(long eapRequests, long sessionTerminations, long sessionAborts)
	{
		assertEquals(counter(messagesReceived, "DER").get(), eapRequests);
		assertEquals(counter(messagesReceived, "DEA").get(), eapRequests);
		assertEquals(counter(messagesReceived, "STR").get(), sessionTerminations);
		assertEquals(counter(messagesReceived, "STA").get(), sessionTerminations);
		assertEquals(counter(messagesReceived, "ASR").get(), sessionAborts);
		assertEquals(counter(messagesReceived, "ASA").get(), sessionAborts);
	}
	
	/** two DERs and one DEA 2001 per session opened, STRs and ASRs served with 2001 */
	private void assertServed(long sessionsOpened, long sessionTerminations, long sessionAborts)
	{
		assertEquals(sendErrors.get(), 0L);
		assertEquals(timeoutsReceived.get(), 0L);
		assertEquals(counter(requestsReceived, "DER").get(), sessionsOpened * 2);
		assertEquals(counter(answersReceived, "DEA").get(), sessionsOpened);
		assertEquals(counter(requestsReceived, "STR").get(), sessionTerminations);
		assertEquals(counter(answersReceived, "STA").get(), sessionTerminations);
		assertEquals(counter(requestsReceived, "ASR").get(), sessionAborts);
		assertEquals(counter(answersReceived, "ASA").get(), sessionAborts);
	}
	
	private static AtomicLong counter(ConcurrentHashMap<String, AtomicLong> counters, String key)
	{
		AtomicLong counter = counters.get(key);
		if(counter==null)
		{
			counters.putIfAbsent(key, new AtomicLong(0L));
			counter = counters.get(key);
		}
		
		return counter;
	}
}

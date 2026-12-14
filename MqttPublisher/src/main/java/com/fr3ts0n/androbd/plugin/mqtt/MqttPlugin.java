package com.fr3ts0n.androbd.plugin.mqtt;

import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.os.Build;
import android.os.Looper;
import android.preference.PreferenceManager;
import android.provider.Settings;
import android.security.KeyChain;
import android.util.Log;
import android.widget.Toast;

import com.fr3ts0n.androbd.plugin.Plugin;
import com.fr3ts0n.androbd.plugin.PluginInfo;

import org.eclipse.paho.client.mqttv3.DisconnectedBufferOptions;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MqttDefaultFilePersistence;
import org.json.JSONException;
import org.json.JSONObject;

import java.net.Socket;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.X509ExtendedKeyManager;

/**
 * AndrOBD MQTT publishing plugin
 * <p>
 * Publish AndrOBD measurements to MQTT broker
 */

public class MqttPlugin
	extends Plugin
	implements Plugin.ConfigurationHandler,
		           Plugin.ActionHandler,
		           Plugin.DataReceiver,
		           SharedPreferences.OnSharedPreferenceChangeListener
{
	static final PluginInfo myInfo = new PluginInfo("MqttPublisher",
		MqttPlugin.class,
		"MQTT publish AndrOBD measurements",
		"Copyright (C) 2017 by fr3ts0n",
		"GPLV3+",
		"https://github.com/fr3ts0n/AndrOBD"
	);
	
	/**
	 * Preference keys
	 */
	static final String MQTT_PREFIX = "mqtt_prefix";
	static final String UPDATE_PERIOD = "update_period";
	static final String MQTT_PROTOCOL = "mqtt_protocol";
	static final String MQTT_HOSTNAME = "mqtt_hostname";
	static final String MQTT_PORT = "mqtt_port";
	static final String MQTT_USERNAME = "mqtt_username";
	static final String MQTT_PASSWORD = "mqtt_password";
	static final String MQTT_CLIENTID = "mqtt_clientid";
	static final String MQTT_RETAIN = "mqtt_retain";
	static final String MQTT_QOS = "mqtt_qos";
	static final String PUBLISH_ALL_ITEMS = "publish_all_items";
	static final String ITEMS_SELECTED = "data_items";
	static final String ITEMS_KNOWN = "known_items";
	static final String MTLS_ENABLED = "mtls_enabled";
	static final String MTLS_CERT_ALIAS = "mtls_cert_alias";
	static final String JSON_PAYLOAD_ENABLED = "json_payload_enabled";
	static final String TEST_CONNECTION = "test_connection";
	
	/**
	 * The data collection
	 */
	static final HashMap<String, String> valueMap = new HashMap<>();
	/**
	 * Capture timestamps (epoch ms) for collected data items
	 */
	static final HashMap<String, Long> timestampMap = new HashMap<>();
	
	SharedPreferences prefs;
	String mqtt_prefix = "";
	
	/*
	  MQTT communication parameter
	 */
	
	/**
	 * MQTT protocol ( tcp:// | ssl:// )
	 */
	String brokerProtocol;
	/**
	 * MQTT host name / IP address
	 */
	String brokerHostName;
	/**
	 * MQTT broker port number
	 */
	int brokerPortNumber;
	/**
	 * MQTT login name
	 */
	String mUsername;
	/**
	 * MQTT login password
	 */
	String mPassword;
	/**
	 * Retain preselection value
	 */
	boolean mRetain = true;
	/**
	 * QOS preselection value
	 */
	int mQos = 1;
	/**
	 * set of items which are known to the plugin
	 */
	protected static HashSet<String> mKnownItems = new HashSet<>();
	/**
	 * Publish all available OBD data items without filtering
	 */
	boolean mPublishAllItems = true;
	/**
	 * set of items to be published
	 */
	HashSet<String> mSelectedItems = new HashSet<>();
	/**
	 * MQTT client id
	 */
	String mClientId = null;
	/**
	 * Period between publishing updates
	 */
	int update_period = 30;
	/**
	 * Enable mTLS client certificate authentication
	 */
	boolean mMtlsEnabled = false;
	/**
	 * Android KeyChain alias for mTLS client certificate
	 */
	String mMtlsCertAlias = null;
	/**
	 * Enable JSON payload with capture timestamp
	 */
	boolean mJsonPayloadEnabled = true;
	/**
	 * Persistent MQTT async client for store-and-forward buffering
	 */
	private final Object clientLock = new Object();
	private MqttAsyncClient mClient = null;
	private String mActiveBrokerUrl = null;
	private String mActiveClientId = null;
	private volatile boolean mIsConnecting = false;
	private volatile boolean mIsPublishing = false;
	private volatile long mLastConnectAttemptMs = 0L;
	private volatile long mLastPublishMs = 0L;
	
	/**
	 * Build a clean, validated Paho MQTT broker URI (e.g. wss://mqtt.nullpointer.games:443).
	 */
	public static String buildBrokerUrl(String protocolPref, String hostPref, int portPref)
	{
		String scheme = (protocolPref != null) ? protocolPref.trim().toLowerCase() : "tcp://";
		if (scheme.endsWith("://"))
		{
			scheme = scheme.substring(0, scheme.length() - 3);
		}
		if (scheme.isEmpty())
		{
			scheme = "tcp";
		}
		
		String host = (hostPref != null) ? hostPref.trim() : "localhost";
		int schemeSep = host.indexOf("://");
		if (schemeSep >= 0)
		{
			String embeddedScheme = host.substring(0, schemeSep).trim().toLowerCase();
			if ("tcp".equals(embeddedScheme) || "ssl".equals(embeddedScheme)
				|| "ws".equals(embeddedScheme) || "wss".equals(embeddedScheme))
			{
				scheme = embeddedScheme;
			}
			host = host.substring(schemeSep + 3).trim();
		}
		
		String path = "";
		int slashIdx = host.indexOf('/');
		if (slashIdx >= 0)
		{
			String rawPath = host.substring(slashIdx).trim();
			if (!"/".equals(rawPath))
			{
				path = rawPath;
			}
			host = host.substring(0, slashIdx).trim();
		}
		
		int port = (portPref > 0) ? portPref : 1883;
		int colonIdx = host.lastIndexOf(':');
		if (colonIdx > 0 && host.indexOf(':') == colonIdx)
		{
			String portStr = host.substring(colonIdx + 1).trim();
			try
			{
				port = Integer.parseInt(portStr);
			}
			catch (NumberFormatException ignored)
			{
			}
			host = host.substring(0, colonIdx).trim();
		}
		if (host.isEmpty())
		{
			host = "localhost";
		}
		
		return scheme + "://" + host + ":" + port + path;
	}
	
	/**
	 * Check whether the broker URI uses TLS (ssl:// or wss://).
	 */
	public static boolean isTlsBrokerUrl(String brokerUrl)
	{
		if (brokerUrl == null) { return false; }
		String lower = brokerUrl.trim().toLowerCase();
		return lower.startsWith("ssl://") || lower.startsWith("wss://");
	}
	
	/**
	 * Get preference int value
	 *
	 * @param key          preference key name
	 * @param defaultValue numeric default value
	 * @return preference int value
	 */
	public static int getPrefsInt(SharedPreferences prefs, String key, int defaultValue)
	{
		int result = defaultValue;
		
		try
		{
			result = Integer.valueOf(prefs.getString(key, String.valueOf(defaultValue)));
		}
		catch (Exception ex)
		{
			// log error message
			Log.e("Prefs", String.format("Preference '%s'(%d): %s", key, result, ex.toString()));
		}
		return result;
	}
	
	/**
	 * Working thread for cyclic publishing updates
	 */
	Thread updateThread = new Thread()
	{
		public void run()
		{
			Log.i("Thread", "started");
			try
			{
				while (!interrupted())
				{
					sleep(update_period * 1000);
					Log.i("Thread", "Publish data");
					performAction();
				}
			}
			catch (InterruptedException ignored)
			{
			}
			Log.i("Thread", "finished");
		}
	};
	
	@Override
	public void onCreate()
	{
		super.onCreate();
		
		// get preferences
		prefs = PreferenceManager.getDefaultSharedPreferences(getApplicationContext());
		prefs.registerOnSharedPreferenceChangeListener(this);
		// get all shared preference values
		onSharedPreferenceChanged(prefs, null);
		
		// set a proper client id if we have none
		if (mClientId == null || mClientId.trim().equals(""))
		{
			mClientId = MqttClient.generateClientId();
			// update preferences with generated client ID
			prefs.edit().putString(MQTT_CLIENTID, mClientId).apply();
		}
		updateThread.start();
	}
	
	@Override
	public int onStartCommand(Intent intent, int flags, int startId)
	{
		if (intent != null)
		{
			final String action = intent.getAction();
			if (DATA.equals(action))
			{
				String dataStr = intent.getStringExtra(EXTRA_DATA);
				if (dataStr != null)
				{
					int eqIdx = dataStr.indexOf('=');
					if (eqIdx > 0)
					{
						onDataUpdate(dataStr.substring(0, eqIdx), dataStr.substring(eqIdx + 1));
					}
				}
				return super.onStartCommand(null, flags, startId);
			}
			if (ACTION.equals(action))
			{
				Toast.makeText(
					getApplicationContext(),
					"MQTT: Publishing " + valueMap.size() + " item(s)",
					Toast.LENGTH_SHORT
				).show();
			}
		}
		return super.onStartCommand(intent, flags, startId);
	}

	@Override
	public void onDestroy()
	{
		// interrupt cyclic thread
		updateThread.interrupt();
		
		// forget about settings changes
		prefs.unregisterOnSharedPreferenceChangeListener(this);
		
		closeClient();
		
		super.onDestroy();
	}
	
	/**
	 * Called when a shared preference is changed, added, or removed. This
	 * may be called even if a preference is set to its existing value.
	 * <p>
	 * <p>This callback will be run on your main thread.
	 *
	 * @param sharedPreferences The {@link SharedPreferences} that received
	 *                          the change.
	 * @param key               The key of the preference that was changed, added, or
	 */
	@Override
	public void onSharedPreferenceChanged(SharedPreferences sharedPreferences, String key)
	{
		if (key == null || MQTT_PREFIX.equals(key))
		{ mqtt_prefix = sharedPreferences.getString(MQTT_PREFIX, "AndrOBD/"); }
		
		if (key == null || UPDATE_PERIOD.equals(key))
		{ update_period = getPrefsInt(sharedPreferences, UPDATE_PERIOD, 30); }
		
		if (key == null || MQTT_PROTOCOL.equals(key))
		{ brokerProtocol = sharedPreferences.getString(MQTT_PROTOCOL, getString(R.string.mqtt_prot_tcp)); }
		
		if (key == null || MQTT_HOSTNAME.equals(key))
		{ brokerHostName = sharedPreferences.getString(MQTT_HOSTNAME, "localhost"); }
		
		if (key == null || MQTT_PORT.equals(key))
		{ brokerPortNumber = getPrefsInt(sharedPreferences, MQTT_PORT, 1883); }
		
		if (key == null || MQTT_USERNAME.equals(key))
		{ mUsername = sharedPreferences.getString(MQTT_USERNAME, "guest"); }
		
		if (key == null || MQTT_PASSWORD.equals(key))
		{ mPassword = sharedPreferences.getString(MQTT_PASSWORD, "guest"); }

		if (key == null || MQTT_CLIENTID.equals(key))
		{ mClientId = sharedPreferences.getString(MQTT_CLIENTID, getString(R.string.app_name))
		                               .replaceAll("\\s+","-"); }

		if (key == null || MQTT_QOS.equals(key))
		{ mQos = getPrefsInt(sharedPreferences, MQTT_QOS, 1); }
		
		if (key == null || MQTT_RETAIN.equals(key))
		{ mRetain = sharedPreferences.getBoolean(MQTT_RETAIN, true); }
		
		if (key == null || PUBLISH_ALL_ITEMS.equals(key))
		{ mPublishAllItems = sharedPreferences.getBoolean(PUBLISH_ALL_ITEMS, true); }
		
		if (key == null || ITEMS_SELECTED.equals(key))
		{
			mSelectedItems =
				(HashSet<String>) sharedPreferences.getStringSet(ITEMS_SELECTED, mSelectedItems);
		}
		
		if (key == null || ITEMS_KNOWN.equals(key))
		{
			mKnownItems =
				(HashSet<String>) sharedPreferences.getStringSet(ITEMS_KNOWN, mKnownItems);
		}
		
		if (key == null || MTLS_ENABLED.equals(key))
		{ mMtlsEnabled = sharedPreferences.getBoolean(MTLS_ENABLED, false); }
		
		if (key == null || MTLS_CERT_ALIAS.equals(key))
		{ mMtlsCertAlias = sharedPreferences.getString(MTLS_CERT_ALIAS, null); }
		
		if (key == null || JSON_PAYLOAD_ENABLED.equals(key))
		{ mJsonPayloadEnabled = sharedPreferences.getBoolean(JSON_PAYLOAD_ENABLED, true); }
		
		if (key != null && (MQTT_PROTOCOL.equals(key)
			|| MQTT_HOSTNAME.equals(key)
			|| MQTT_PORT.equals(key)
			|| MQTT_USERNAME.equals(key)
			|| MQTT_PASSWORD.equals(key)
			|| MQTT_CLIENTID.equals(key)
			|| MTLS_ENABLED.equals(key)
			|| MTLS_CERT_ALIAS.equals(key)))
		{
			new Thread(() -> {
				closeClient();
				publishData();
			}).start();
		}
	}
	
	/**
	 * Diagnostic and SSLSocketFactory holder for mTLS connections.
	 */
	public static class MtlsContext
	{
		public final String brokerUri;
		public final boolean mtlsEnabled;
		public final String alias;
		public boolean keyChainLoaded = false;
		public String keyAlgorithm = "N/A";
		public int chainLength = 0;
		public String subjectDn = "N/A";
		public String issuerDn = "N/A";
		public volatile boolean handshakeRequestedCert = false;
		public SSLSocketFactory socketFactory = null;
		
		public MtlsContext(String brokerUri, boolean mtlsEnabled, String alias)
		{
			this.brokerUri = brokerUri;
			this.mtlsEnabled = mtlsEnabled;
			this.alias = (alias != null) ? alias.trim() : "";
		}
		
		public String formatDiagnostics()
		{
			StringBuilder sb = new StringBuilder();
			sb.append("Broker URI: ").append(brokerUri).append("\n");
			sb.append("mTLS Enabled: ").append(mtlsEnabled)
			  .append(", Alias: ").append(alias.isEmpty() ? "none" : alias).append("\n");
			sb.append("KeyChain Loaded: ").append(keyChainLoaded)
			  .append(" (Key: ").append(keyAlgorithm)
			  .append(", Chain len: ").append(chainLength)
			  .append(", Subject: ").append(subjectDn)
			  .append(", Issuer: ").append(issuerDn).append(")\n");
			sb.append("TLS Handshake Requested Client Cert (chooseClientAlias called): ")
			  .append(handshakeRequestedCert);
			return sb.toString();
		}
	}
	
	/**
	 * Build an MtlsContext with an X509ExtendedKeyManager that unconditionally returns
	 * the configured alias and records handshake diagnostics.
	 */
	public static MtlsContext buildMtlsContext(
		final Context context,
		final String brokerUri,
		final boolean mtlsEnabled,
		final String rawAlias) throws Exception
	{
		final MtlsContext ctx = new MtlsContext(brokerUri, mtlsEnabled, rawAlias);
		if (!mtlsEnabled || ctx.alias.isEmpty() || !isTlsBrokerUrl(brokerUri))
		{
			return ctx;
		}
		
		final String alias = ctx.alias;
		final PrivateKey privateKey = KeyChain.getPrivateKey(context, alias);
		final X509Certificate[] certChain = KeyChain.getCertificateChain(context, alias);
		if (privateKey == null || certChain == null || certChain.length == 0)
		{
			throw new IllegalStateException("Unable to load client certificate or key for alias: " + alias);
		}
		
		ctx.keyChainLoaded = true;
		ctx.keyAlgorithm = privateKey.getAlgorithm();
		ctx.chainLength = certChain.length;
		ctx.subjectDn = String.valueOf(certChain[0].getSubjectDN());
		ctx.issuerDn = String.valueOf(certChain[0].getIssuerDN());
		
		final X509ExtendedKeyManager customKeyManager = new X509ExtendedKeyManager()
		{
			@Override
			public String[] getClientAliases(String keyType, Principal[] issuers)
			{
				ctx.handshakeRequestedCert = true;
				return new String[]{ alias };
			}
			
			@Override
			public String chooseClientAlias(String[] keyType, Principal[] issuers, Socket socket)
			{
				ctx.handshakeRequestedCert = true;
				return alias;
			}
			
			@Override
			public String chooseEngineClientAlias(String[] keyType, Principal[] issuers, SSLEngine engine)
			{
				ctx.handshakeRequestedCert = true;
				return alias;
			}
			
			@Override
			public String[] getServerAliases(String keyType, Principal[] issuers)
			{
				return null;
			}
			
			@Override
			public String chooseServerAlias(String keyType, Principal[] issuers, Socket socket)
			{
				return null;
			}
			
			@Override
			public String chooseEngineServerAlias(String keyType, Principal[] issuers, SSLEngine engine)
			{
				return null;
			}
			
			@Override
			public X509Certificate[] getCertificateChain(String requestedAlias)
			{
				return certChain;
			}
			
			@Override
			public PrivateKey getPrivateKey(String requestedAlias)
			{
				return privateKey;
			}
		};
		
		SSLContext sslContext = SSLContext.getInstance("TLS");
		sslContext.init(new KeyManager[]{ customKeyManager }, null, null);
		ctx.socketFactory = sslContext.getSocketFactory();
		return ctx;
	}
	
	public static SSLSocketFactory createMtlsSocketFactory(final Context context, final String alias) throws Exception
	{
		return buildMtlsContext(context, "wss://localhost:443", true, alias).socketFactory;
	}
	
	private SSLSocketFactory createMtlsSocketFactory(final String alias) throws Exception
	{
		return createMtlsSocketFactory(getApplicationContext(), alias);
	}
	
	/**
	 * Build Paho DisconnectedBufferOptions for offline store-and-forward queuing.
	 */
	private DisconnectedBufferOptions createDisconnectedBufferOptions()
	{
		DisconnectedBufferOptions bufferOpts = new DisconnectedBufferOptions();
		bufferOpts.setBufferEnabled(true);
		bufferOpts.setBufferSize(10000);
		bufferOpts.setPersistBuffer(true);
		bufferOpts.setDeleteOldestMessages(true);
		return bufferOpts;
	}
	
	/**
	 * Get or initialize the persistent disk-backed MqttAsyncClient.
	 */
	private MqttAsyncClient getOrCreateClient(final String brokerUrl) throws MqttException
	{
		synchronized (clientLock)
		{
			if (mClient == null
				|| !brokerUrl.equals(mActiveBrokerUrl)
				|| (mClientId != null && !mClientId.equals(mActiveClientId)))
			{
				closeClient();
				MqttDefaultFilePersistence persistence =
					new MqttDefaultFilePersistence(getApplicationContext().getFilesDir().getAbsolutePath());
				final MqttAsyncClient client = new MqttAsyncClient(brokerUrl, mClientId, persistence);
				final DisconnectedBufferOptions bufferOpts = createDisconnectedBufferOptions();
				client.setBufferOpts(bufferOpts);
				client.setCallback(new MqttCallbackExtended()
				{
					@Override
					public void connectComplete(boolean reconnect, String serverURI)
					{
						Log.i("MQTT", "Connected: " + serverURI + " (reconnect=" + reconnect + ")");
						if (!reconnect)
						{
							client.setBufferOpts(createDisconnectedBufferOptions());
						}
					}
					
					@Override
					public void connectionLost(Throwable cause)
					{
						Log.w("MQTT", "Connection lost", cause);
					}
					
					@Override
					public void messageArrived(String topic, MqttMessage message)
					{
					}
					
					@Override
					public void deliveryComplete(IMqttDeliveryToken token)
					{
					}
				});
				mClient = client;
				mActiveBrokerUrl = brokerUrl;
				mActiveClientId = mClientId;
			}
			return mClient;
		}
	}
	
	/**
	 * Close and clean up the active MQTT client instance.
	 */
	private void closeClient()
	{
		synchronized (clientLock)
		{
			if (mClient != null)
			{
				try
				{
					if (mClient.isConnected())
					{
						mClient.disconnect().waitForCompletion(2000);
					}
				}
				catch (MqttException ignored)
				{
				}
				try
				{
					mClient.close();
				}
				catch (MqttException ignored)
				{
				}
				mClient = null;
				mActiveBrokerUrl = null;
				mActiveClientId = null;
			}
		}
	}
	
	/**
	 * Format value payload as JSON with capture timestamp or legacy raw string.
	 */
	private String formatPayload(String rawValue, long captureTimeMs)
	{
		if (!mJsonPayloadEnabled)
		{
			return rawValue;
		}
		try
		{
			JSONObject json = new JSONObject();
			json.put("ts", captureTimeMs);
			try
			{
				double numericVal = Double.parseDouble(rawValue);
				if (!Double.isNaN(numericVal) && !Double.isInfinite(numericVal))
				{
					json.put("val", numericVal);
				}
				else
				{
					json.put("val", rawValue);
				}
			}
			catch (NumberFormatException | NullPointerException ex)
			{
				json.put("val", rawValue);
			}
			return json.toString();
		}
		catch (JSONException e)
		{
			Log.e("MQTT", "Failed to serialize JSON payload", e);
			return rawValue;
		}
	}
	
	/**
	 * get own plugin info
	 */
	@Override
	public PluginInfo getPluginInfo()
	{
		return myInfo;
	}
	
	/**
	 * Perform intended action of the plugin
	 */
	@Override
	public void performAction()
	{
		if (Looper.myLooper() == Looper.getMainLooper())
		{
			new Thread(this::publishData).start();
		}
		else
		{
			publishData();
		}
	}
	
	/**
	 * Connect to MQTT broker (with optional mTLS and store-and-forward buffering)
	 * and publish collected data off the main thread.
	 */
	private void publishData()
	{
		if (mIsPublishing) { return; }
		mIsPublishing = true;
		try
		{
			if (prefs == null)
			{
				prefs = PreferenceManager.getDefaultSharedPreferences(getApplicationContext());
				onSharedPreferenceChanged(prefs, null);
			}
			
			final String BROKER_URL = buildBrokerUrl(brokerProtocol, brokerHostName, brokerPortNumber);
			final MqttAsyncClient client = getOrCreateClient(BROKER_URL);
			synchronized (clientLock)
			{
				if (!client.isConnected() && !mIsConnecting)
				{
					mIsConnecting = true;
					mLastConnectAttemptMs = System.currentTimeMillis();
					Log.i("MQTT", "Connect: " + BROKER_URL);
					final MqttConnectOptions options = new MqttConnectOptions();
					options.setCleanSession(false);
					options.setAutomaticReconnect(true);
					options.setConnectionTimeout(10);
					if (mUsername != null && !mUsername.trim().equals(""))
					{
						options.setUserName(mUsername);
						options.setPassword((mPassword != null ? mPassword : "").toCharArray());
					}
					try
					{
						MtlsContext mtlsCtx = buildMtlsContext(
							getApplicationContext(),
							BROKER_URL,
							mMtlsEnabled,
							mMtlsCertAlias
						);
						if (mtlsCtx.socketFactory != null)
						{
							options.setSocketFactory(mtlsCtx.socketFactory);
						}
						client.connect(options).waitForCompletion();
						Log.i("MQTT", "mTLS state: " + mtlsCtx.formatDiagnostics().replace('\n', ' '));
					}
					catch (Exception connectEx)
					{
						Log.w("MQTT", "Connect failed; queueing messages in offline buffer", connectEx);
					}
					finally
					{
						mIsConnecting = false;
					}
				}
			}
			
			if (valueMap.isEmpty()) { return; }
			
			mLastPublishMs = System.currentTimeMillis();
			final int publishQos = Math.max(1, mQos);
			final String prefix = (mqtt_prefix == null || mqtt_prefix.isEmpty())
				? ""
				: (mqtt_prefix.endsWith("/") ? mqtt_prefix : (mqtt_prefix + "/"));
			synchronized (valueMap)
			{
				// loop through data items
				for (Map.Entry<String, String> entry : valueMap.entrySet())
				{
					String key = entry.getKey();
					String topic = prefix + key;
					String rawValue = entry.getValue();
					Long captureTimeObj = timestampMap.get(key);
					long captureTimeMs = (captureTimeObj != null) ? captureTimeObj : System.currentTimeMillis();
					String payload = formatPayload(rawValue, captureTimeMs);
					// publish topic (queued into Paho DisconnectedMessageBuffer when offline)
					client.publish(topic, payload.getBytes(), publishQos, mRetain);
					// Log message
					Log.d("MQTT", "Published data. Topic: " + topic + " Message: " + payload);
				}
			}
		}
		catch (Throwable e)
		{
			Log.e("MQTT", "Publish", e);
		}
		finally
		{
			mIsPublishing = false;
		}
	}
	
	/**
	 * Result container for the "Test MQTT Connection" action in SettingsActivity.
	 */
	public static class ConnectionTestResult
	{
		public final boolean success;
		public final String title;
		public final String message;
		
		public ConnectionTestResult(boolean success, String title, String message)
		{
			this.success = success;
			this.title = title;
			this.message = message;
		}
	}
	
	/**
	 * Synchronous connection and publish test invoked from SettingsActivity.
	 *
	 * @param context Android Context
	 * @return ConnectionTestResult containing status, error/cause chain, and mTLS diagnostics
	 */
	public static ConnectionTestResult runConnectionTest(Context context)
	{
		SharedPreferences sp = PreferenceManager.getDefaultSharedPreferences(context);
		String protocol = sp.getString(MQTT_PROTOCOL, context.getString(R.string.mqtt_prot_tcp));
		String host = sp.getString(MQTT_HOSTNAME, "localhost");
		int port = getPrefsInt(sp, MQTT_PORT, 1883);
		String brokerUrl = buildBrokerUrl(protocol, host, port);
		
		String username = sp.getString(MQTT_USERNAME, "guest");
		String password = sp.getString(MQTT_PASSWORD, "guest");
		String baseClientId = sp.getString(MQTT_CLIENTID, context.getString(R.string.app_name))
			.replaceAll("\\s+", "-");
		if (baseClientId.isEmpty())
		{
			baseClientId = MqttClient.generateClientId();
		}
		String testClientId = baseClientId + "-test-" + (System.currentTimeMillis() % 10000);
		
		boolean mtlsEnabled = sp.getBoolean(MTLS_ENABLED, false);
		String mtlsAlias = sp.getString(MTLS_CERT_ALIAS, null);
		
		String rawPrefix = sp.getString(MQTT_PREFIX, "car/");
		String prefix = (rawPrefix == null || rawPrefix.trim().isEmpty())
			? "car/"
			: (rawPrefix.trim().endsWith("/") ? rawPrefix.trim() : (rawPrefix.trim() + "/"));
		String testTopic = prefix + "test";
		
		MtlsContext mtlsCtx = new MtlsContext(brokerUrl, mtlsEnabled, mtlsAlias);
		MqttAsyncClient testClient = null;
		try
		{
			mtlsCtx = buildMtlsContext(context, brokerUrl, mtlsEnabled, mtlsAlias);
			
			JSONObject json = new JSONObject();
			json.put("ts", System.currentTimeMillis());
			json.put("val", "connection_test");
			String payload = json.toString();
			
			MqttDefaultFilePersistence persistence =
				new MqttDefaultFilePersistence(context.getFilesDir().getAbsolutePath());
			testClient = new MqttAsyncClient(brokerUrl, testClientId, persistence);
			
			MqttConnectOptions options = new MqttConnectOptions();
			options.setCleanSession(true);
			options.setAutomaticReconnect(false);
			options.setConnectionTimeout(15);
			if (username != null && !username.trim().isEmpty())
			{
				options.setUserName(username.trim());
				options.setPassword((password != null ? password : "").toCharArray());
			}
			if (mtlsCtx.socketFactory != null)
			{
				options.setSocketFactory(mtlsCtx.socketFactory);
			}
			
			testClient.connect(options).waitForCompletion(15000);
			testClient.publish(testTopic, payload.getBytes(), 1, false).waitForCompletion(10000);
			try
			{
				testClient.disconnect().waitForCompletion(3000);
			}
			catch (Exception ignored)
			{
			}
			
			String msg = "SUCCESS! Connected and published to " + brokerUrl
				+ "\nTopic: " + testTopic
				+ "\nPayload: " + payload
				+ "\n\n" + mtlsCtx.formatDiagnostics();
			return new ConnectionTestResult(true, "MQTT Connection Test", msg);
		}
		catch (Throwable t)
		{
			StringBuilder sb = new StringBuilder();
			sb.append(t.toString());
			Throwable cause = t.getCause();
			int depth = 0;
			while (cause != null && depth < 6)
			{
				sb.append("\n\nCaused by:\n").append(cause.toString());
				if (cause.getCause() == cause)
				{
					break;
				}
				cause = cause.getCause();
				depth++;
			}
			sb.append("\n\n").append(mtlsCtx.formatDiagnostics());
			return new ConnectionTestResult(false, "MQTT Connection Failed", sb.toString());
		}
		finally
		{
			if (testClient != null)
			{
				try
				{
					testClient.close();
				}
				catch (Exception ignored)
				{
				}
			}
		}
	}
	
	/**
	 * Handle configuration request.
	 * Perform plugin configuration
	 */
	@Override
	public void performConfigure()
	{
		if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q
			&& !Settings.canDrawOverlays(getApplicationContext()))
		{
			Toast.makeText(
				getApplicationContext(),
				"Open AndrOBD MqttPublisher from launcher, or grant 'Display over other apps' to open from AndrOBD",
				Toast.LENGTH_LONG
			).show();
		}
		Intent cfgIntent = new Intent(getApplicationContext(), SettingsActivity.class);
		cfgIntent.setFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
		startActivity(cfgIntent);
	}
	
	/**
	 * Handle data list update.
	 *
	 * @param csvString CSV data string in format key;value
	 */
	@Override
	public void onDataListUpdate(String csvString)
	{
		if (csvString == null) { return; }
		long now = System.currentTimeMillis();
		if (prefs == null)
		{
			prefs = PreferenceManager.getDefaultSharedPreferences(getApplicationContext());
		}
		boolean publishAll = (prefs != null)
			? prefs.getBoolean(PUBLISH_ALL_ITEMS, true)
			: mPublishAllItems;
		mPublishAllItems = publishAll;
		// append unknown items to list of known items
		//noinspection SynchronizeOnNonFinalField
		synchronized (mKnownItems)
		{
			for (String csvLine : csvString.split("\n"))
			{
				String[] fields = csvLine.split(";");
				if (fields.length > 0 && !fields[0].isEmpty())
				{
					mKnownItems.add(fields[0]);
					if (fields.length > 2 && !fields[2].isEmpty()
						&& (publishAll || (mSelectedItems != null && mSelectedItems.contains(fields[0]))))
					{
						synchronized (valueMap)
						{
							valueMap.put(fields[0], fields[2]);
							timestampMap.put(fields[0], now);
						}
					}
				}
			}
			// store known items as preference
			if (prefs != null)
			{
				prefs.edit().putStringSet(ITEMS_KNOWN, mKnownItems).apply();
			}
		}
		triggerLazyConnectAndPublish();
	}
	
	/**
	 * Handle data update.
	 *
	 * @param key   Key of data change
	 * @param value New value of data change
	 */
	@Override
	public void onDataUpdate(String key, String value)
	{
		long captureTimeMs = System.currentTimeMillis();
		if (prefs == null)
		{
			prefs = PreferenceManager.getDefaultSharedPreferences(getApplicationContext());
		}
		boolean publishAll = (prefs != null)
			? prefs.getBoolean(PUBLISH_ALL_ITEMS, true)
			: mPublishAllItems;
		mPublishAllItems = publishAll;
		synchronized (valueMap)
		{
			// add value if it is to be published ...
			if (publishAll || (mSelectedItems != null && mSelectedItems.contains(key)))
			{
				valueMap.put(key, value);
				timestampMap.put(key, captureTimeMs);
			}
		}
		triggerLazyConnectAndPublish();
	}
	
	/**
	 * Lazily ensure the MQTT client connects and periodically flushes data when updates arrive.
	 */
	private void triggerLazyConnectAndPublish()
	{
		long now = System.currentTimeMillis();
		boolean disconnected = (mClient == null || (!mClient.isConnected() && !mIsConnecting));
		boolean connectDue = disconnected && (now - mLastConnectAttemptMs >= 5000L);
		boolean publishDue = !mIsPublishing
			&& (mLastPublishMs == 0L || (now - mLastPublishMs >= Math.max(1, update_period) * 1000L));
		if (connectDue || publishDue)
		{
			if (connectDue)
			{
				mLastConnectAttemptMs = now;
			}
			if (publishDue)
			{
				mLastPublishMs = now;
			}
			new Thread(this::publishData).start();
		}
	}
}

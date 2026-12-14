package com.fr3ts0n.androbd.plugin.mqtt;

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
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.X509KeyManager;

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
	}
	
	/**
	 * Create a custom SSLSocketFactory using a hardware-backed client certificate
	 * from the Android KeyChain while preserving the system trust store.
	 *
	 * @param alias KeyChain certificate alias
	 * @return configured SSLSocketFactory
	 * @throws Exception if key/cert retrieval or SSLContext initialization fails
	 */
	private SSLSocketFactory createMtlsSocketFactory(final String alias) throws Exception
	{
		final PrivateKey privateKey = KeyChain.getPrivateKey(getApplicationContext(), alias);
		final X509Certificate[] certChain = KeyChain.getCertificateChain(getApplicationContext(), alias);
		if (privateKey == null || certChain == null || certChain.length == 0)
		{
			throw new IllegalStateException("Unable to load client certificate or key for alias: " + alias);
		}
		
		final X509KeyManager customKeyManager = new X509KeyManager()
		{
			@Override
			public String[] getClientAliases(String keyType, Principal[] issuers)
			{
				return new String[]{ alias };
			}
			
			@Override
			public String chooseClientAlias(String[] keyType, Principal[] issuers, Socket socket)
			{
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
		return sslContext.getSocketFactory();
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
		// Nothing to be sent - finished!
		if (valueMap.isEmpty()) { return; }
		
		// set URL
		final String BROKER_URL = brokerProtocol + brokerHostName + ":" + brokerPortNumber;
		
		try
		{
			final MqttAsyncClient client = getOrCreateClient(BROKER_URL);
			synchronized (clientLock)
			{
				if (!client.isConnected())
				{
					Log.i("MQTT", "Connect: " + BROKER_URL);
					final MqttConnectOptions options = new MqttConnectOptions();
					options.setCleanSession(false);
					options.setAutomaticReconnect(true);
					options.setConnectionTimeout(10);
					if (mUsername != null && !mUsername.trim().equals(""))
					{
						options.setUserName(mUsername);
						options.setPassword(mPassword.toCharArray());
					}
					try
					{
						if (mMtlsEnabled
							&& mMtlsCertAlias != null && !mMtlsCertAlias.trim().isEmpty()
							&& brokerProtocol != null
							&& (brokerProtocol.startsWith("ssl://") || brokerProtocol.startsWith("wss://")))
						{
							options.setSocketFactory(createMtlsSocketFactory(mMtlsCertAlias.trim()));
						}
						client.connect(options).waitForCompletion();
					}
					catch (Exception connectEx)
					{
						Log.w("MQTT", "Connect failed; queueing messages in offline buffer", connectEx);
					}
				}
			}
			
			final int publishQos = Math.max(1, mQos);
			synchronized (valueMap)
			{
				// loop through data items
				for (Map.Entry<String, String> entry : valueMap.entrySet())
				{
					String key = entry.getKey();
					String topic = mqtt_prefix + key;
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
		catch (MqttException e)
		{
			Log.e("MQTT", "Publish", e);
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
		// append unknown items to list of known items
		//noinspection SynchronizeOnNonFinalField
		synchronized (mKnownItems)
		{
			for (String csvLine : csvString.split("\n"))
			{
				String[] fields = csvLine.split(";");
				if (fields.length > 0)
				{
					mKnownItems.add(fields[0]);
				}
			}
			// store known items as preference
			prefs.edit().putStringSet(ITEMS_KNOWN, mKnownItems).apply();
		}
		// clear the map of received values
		synchronized (valueMap)
		{
			valueMap.clear();
			timestampMap.clear();
		}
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
		boolean publishAll = (prefs != null)
			? prefs.getBoolean(PUBLISH_ALL_ITEMS, true)
			: mPublishAllItems;
		synchronized (valueMap)
		{
			// add value if it is to be published ...
			if (publishAll || mSelectedItems.contains(key))
			{
				valueMap.put(key, value);
				timestampMap.put(key, captureTimeMs);
			}
		}
	}
}

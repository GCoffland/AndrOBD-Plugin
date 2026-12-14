package com.fr3ts0n.androbd.plugin.mqtt;


import android.app.AlertDialog;
import android.content.SharedPreferences;
import android.graphics.Insets;
import android.os.Build;
import android.os.Bundle;
import android.preference.CheckBoxPreference;
import android.preference.MultiSelectListPreference;
import android.preference.Preference;
import android.preference.PreferenceActivity;
import android.preference.PreferenceManager;
import android.security.KeyChain;
import android.view.View;
import android.view.WindowInsets;
import android.widget.Toast;

import java.util.Arrays;
import java.util.Comparator;

public class SettingsActivity extends PreferenceActivity
{
    @Override
    public void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        addPreferencesFromResource(R.xml.settings);
        setupEdgeToEdgeInsets();
        // initialize test connection button
        initTestConnectionButton();
        // initialize data item selection
        initItemSelection();
        // initialize mTLS client certificate alias selection
        initMtlsCertSelection();
    }

    /**
     * Initialize the "Test MQTT Connection" preference button at the top of Settings.
     */
    void initTestConnectionButton()
    {
        final Preference testPref = findPreference(MqttPlugin.TEST_CONNECTION);
        if (testPref == null)
        {
            return;
        }

        testPref.setOnPreferenceClickListener(preference -> {
            Toast.makeText(SettingsActivity.this, "Connecting to MQTT broker...", Toast.LENGTH_SHORT).show();
            new Thread(() -> {
                String dialogTitle;
                String dialogMessage;
                try
                {
                    dialogTitle = "MQTT Connection Test";
                    dialogMessage = MqttPlugin.runConnectionTest(getApplicationContext());
                }
                catch (Throwable t)
                {
                    dialogTitle = "MQTT Connection Failed";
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
                    dialogMessage = sb.toString();
                }

                final String finalTitle = dialogTitle;
                final String finalMessage = dialogMessage;
                runOnUiThread(() -> {
                    if (!isFinishing())
                    {
                        new AlertDialog.Builder(SettingsActivity.this)
                            .setTitle(finalTitle)
                            .setMessage(finalMessage)
                            .setPositiveButton(android.R.string.ok, null)
                            .show();
                    }
                });
            }).start();
            return true;
        });
    }

    /**
     * Apply system bar and display cutout insets only to the root container
     * on edge-to-edge Android (targetSdk 36) without mutating child preference rows.
     */
    void setupEdgeToEdgeInsets()
    {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R)
        {
            View content = findViewById(android.R.id.content);
            if (content != null)
            {
                content.setOnApplyWindowInsetsListener((v, insets) -> {
                    Insets bars = insets.getInsets(
                        WindowInsets.Type.systemBars() | WindowInsets.Type.displayCutout()
                    );
                    v.setPadding(bars.left, bars.top, bars.right, bars.bottom);
                    return WindowInsets.CONSUMED;
                });
            }
        }
    }

    /**
     * Initialize mTLS client certificate alias selector via Android KeyChain
     */
    void initMtlsCertSelection()
    {
        final SharedPreferences prefs = PreferenceManager.getDefaultSharedPreferences(this);
        final Preference certAliasPref = findPreference(MqttPlugin.MTLS_CERT_ALIAS);
        if (certAliasPref == null)
        {
            return;
        }

        String currentAlias = prefs.getString(MqttPlugin.MTLS_CERT_ALIAS, null);
        certAliasPref.setSummary(
            (currentAlias != null && !currentAlias.isEmpty())
                ? currentAlias
                : getString(R.string.mtls_cert_alias_none)
        );

        certAliasPref.setOnPreferenceClickListener(preference -> {
            String existingAlias = prefs.getString(MqttPlugin.MTLS_CERT_ALIAS, null);
            KeyChain.choosePrivateKeyAlias(
                SettingsActivity.this,
                alias -> {
                    prefs.edit().putString(MqttPlugin.MTLS_CERT_ALIAS, alias).apply();
                    runOnUiThread(() -> certAliasPref.setSummary(
                        (alias != null && !alias.isEmpty())
                            ? alias
                            : getString(R.string.mtls_cert_alias_none)
                    ));
                },
                null,
                null,
                null,
                -1,
                existingAlias
            );
            return true;
        });
    }
    
    /**
     * Initialize selection of data items to be published
     * from list of data items currently known
     */
    void initItemSelection()
    {
        // get collected data items from set of known data items
        CharSequence[] items = new CharSequence[MqttPlugin.mKnownItems.size()];
        items = MqttPlugin.mKnownItems.toArray(items);
        // sort array to make it readable
        Arrays.sort(items, new Comparator<CharSequence>()
        {
            @Override
            public int compare(CharSequence o1, CharSequence o2)
            {
                return o1.toString().compareTo(o2.toString());
            }
        });

        // assign list to preference selection
        final MultiSelectListPreference pref = (MultiSelectListPreference)findPreference(MqttPlugin.ITEMS_SELECTED);
        pref.setEntries(items);
        pref.setEntryValues(items);

        final CheckBoxPreference publishAllPref = (CheckBoxPreference)findPreference(MqttPlugin.PUBLISH_ALL_ITEMS);
        if (publishAllPref != null)
        {
            pref.setEnabled(!publishAllPref.isChecked());
            publishAllPref.setOnPreferenceChangeListener((preference, newValue) -> {
                pref.setEnabled(!Boolean.TRUE.equals(newValue));
                return true;
            });
        }
    }
}
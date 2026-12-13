package com.fr3ts0n.androbd.plugin.mqtt;


import android.content.SharedPreferences;
import android.os.Bundle;
import android.preference.MultiSelectListPreference;
import android.preference.Preference;
import android.preference.PreferenceActivity;
import android.preference.PreferenceManager;
import android.security.KeyChain;

import java.util.Arrays;
import java.util.Comparator;

public class SettingsActivity extends PreferenceActivity
{
    @Override
    public void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        addPreferencesFromResource(R.xml.settings);
        // initialize data item selection
        initItemSelection();
        // initialize mTLS client certificate alias selection
        initMtlsCertSelection();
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
        MultiSelectListPreference pref = (MultiSelectListPreference)findPreference(MqttPlugin.ITEMS_SELECTED);
        pref.setEntries(items);
        pref.setEntryValues(items);
    }
}
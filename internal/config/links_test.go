package config

import "testing"

func TestLoadReadsTheLinkBaseURLs(t *testing.T) {
	c, err := Load(withRequired(t, env{
		EnvLucarneURL: "https://lucarne.example/", EnvLucarneCluster: "homelab",
		EnvSillageURL: "http://sillage.example/base//",
	}).get)
	if err != nil {
		t.Fatal(err)
	}
	if c.LucarneURL != "https://lucarne.example" || c.LucarneCluster != "homelab" ||
		c.SillageURL != "http://sillage.example/base" {
		t.Fatalf("links = %q %q %q, want the URLs without their trailing slashes and the cluster",
			c.LucarneURL, c.LucarneCluster, c.SillageURL)
	}
}

func TestLoadRefusesInvalidLinkSettings(t *testing.T) {
	const notBase = ": is not an http(s) base URL with a host and no query or fragment"
	cases := []struct {
		name string
		env  env
		want string
	}{
		{"lucarne without cluster", env{EnvLucarneURL: "https://l.example"},
			"FONDERIE_LUCARNE_URL set without FONDERIE_LUCARNE_CLUSTER: set them together or not at all"},
		{"cluster without lucarne", env{EnvLucarneCluster: "homelab"},
			"FONDERIE_LUCARNE_CLUSTER set without FONDERIE_LUCARNE_URL: set them together or not at all"},
		{"cluster not a label", env{EnvLucarneURL: "https://l.example", EnvLucarneCluster: "Home_Lab"},
			`FONDERIE_LUCARNE_CLUSTER: "Home_Lab" is not a DNS label`},
		{"lucarne relative", env{EnvLucarneURL: "lucarne.example", EnvLucarneCluster: "homelab"},
			"FONDERIE_LUCARNE_URL" + notBase},
		{"sillage another scheme", env{EnvSillageURL: "ftp://s.example"}, "FONDERIE_SILLAGE_URL" + notBase},
		{"lucarne no host", env{EnvLucarneURL: "https:///open", EnvLucarneCluster: "homelab"},
			"FONDERIE_LUCARNE_URL" + notBase},
		{"sillage no host", env{EnvSillageURL: "https://"}, "FONDERIE_SILLAGE_URL" + notBase},
		{"sillage credentials", env{EnvSillageURL: "https://u:secret@s.example"},
			"FONDERIE_SILLAGE_URL: carries credentials, which a base URL must not"},
		{"sillage user only", env{EnvSillageURL: "https://u@s.example"},
			"FONDERIE_SILLAGE_URL: carries credentials, which a base URL must not"},
		{"sillage query", env{EnvSillageURL: "https://s.example?a=b"}, "FONDERIE_SILLAGE_URL" + notBase},
		{"sillage empty query", env{EnvSillageURL: "https://s.example?"}, "FONDERIE_SILLAGE_URL" + notBase},
		{"sillage fragment", env{EnvSillageURL: "https://s.example#x"}, "FONDERIE_SILLAGE_URL" + notBase},
		{"sillage empty fragment", env{EnvSillageURL: "https://s.example#"}, "FONDERIE_SILLAGE_URL" + notBase},
		{"sillage scheme-less credentials", env{EnvSillageURL: "user:secret@sillage.example"},
			"FONDERIE_SILLAGE_URL" + notBase},
		{"sillage token in query", env{EnvSillageURL: "https://s.example?key=secret"},
			"FONDERIE_SILLAGE_URL" + notBase},
		{"sillage unparsable", env{EnvSillageURL: "https://u:secret@s.example/%zz"}, "FONDERIE_SILLAGE_URL: is not a valid URL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := loadError(t, tc.env); got != tc.want {
				t.Fatalf("err = %q, want %q", got, tc.want)
			}
		})
	}
}

package credential

import (
	"errors"
	"fmt"

	"github.com/godbus/dbus/v5"
	ss "github.com/zalando/go-keyring/secret_service"
)

var errSecretNotFound = errors.New("secret not found")

// These attributes match the existing Linux keyring provider so that saved
// credentials remain accessible after upgrading.
func secretServiceItem(svc *ss.SecretService, key string) (dbus.ObjectPath, error) {
	collection := svc.GetLoginCollection()
	if err := svc.Unlock(collection.Path()); err != nil {
		return "", err
	}
	items, err := svc.SearchItems(collection, map[string]string{"username": key, "service": "mag"})
	if err != nil {
		return "", err
	}
	if len(items) == 0 {
		return "", errSecretNotFound
	}
	return items[0], nil
}

func secretServiceGet(key string) (string, error) {
	svc, err := ss.NewSecretService()
	if err != nil {
		return "", err
	}
	item, err := secretServiceItem(svc, key)
	if err != nil {
		return "", err
	}
	session, err := svc.OpenSession()
	if err != nil {
		return "", err
	}
	defer svc.Close(session)
	if err := svc.Unlock(item); err != nil {
		return "", err
	}
	secret, err := svc.GetSecret(item, session.Path())
	if err != nil {
		return "", err
	}
	return string(secret.Value), nil
}

func secretServiceSet(key, value string) error {
	svc, err := ss.NewSecretService()
	if err != nil {
		return err
	}
	session, err := svc.OpenSession()
	if err != nil {
		return err
	}
	defer svc.Close(session)
	collection := svc.GetLoginCollection()
	if err := svc.Unlock(collection.Path()); err != nil {
		return err
	}
	return svc.CreateItem(collection, fmt.Sprintf("Password for '%s' on 'mag'", key),
		map[string]string{"username": key, "service": "mag"}, ss.NewSecret(session.Path(), value))
}

func secretServiceDelete(key string) error {
	svc, err := ss.NewSecretService()
	if err != nil {
		return err
	}
	item, err := secretServiceItem(svc, key)
	if err != nil {
		return err
	}
	return svc.Delete(item)
}

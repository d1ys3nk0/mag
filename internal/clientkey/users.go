package clientkey

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"time"
)

type User struct {
	ID          string      `json:"id"`
	Name        string      `json:"name"`
	Permissions Permissions `json:"permissions"`
	CreatedAt   *time.Time  `json:"created_at"`
	DeletedAt   *time.Time  `json:"deleted_at"`
}

func nowUTC() *time.Time {
	now := time.Now().UTC()
	return &now
}

func (r Registry) CreateUser(name string, p Permissions) (User, error) {
	user := User{ID: rand.Text(), Name: strings.TrimSpace(name), Permissions: p, CreatedAt: nowUTC()}
	err := r.update(func(data *registryData) error {
		if !validName(user.Name) || !p.valid() {
			return errors.New("invalid username or permissions")
		}
		if _, err := data.userByName(user.Name); err == nil {
			return errors.New("username already exists")
		}
		if _, err := data.userByID(user.ID); err == nil {
			return errors.New("duplicate user ID; retry creation")
		}
		data.Users = append(data.Users, user)
		return nil
	})
	return user, err
}

func (r Registry) Users() ([]User, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := r.load(ctx)
	return data.Users, err
}

func (r Registry) User(name string) (User, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := r.load(ctx)
	if err != nil {
		return User{}, err
	}
	user, err := data.userByName(name)
	if err != nil {
		return User{}, err
	}
	return *user, nil
}

func (r Registry) UserByID(id string) (User, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := r.load(ctx)
	if err != nil {
		return User{}, err
	}
	user, err := data.userByID(id)
	if err != nil {
		return User{}, err
	}
	return *user, nil
}

func (r Registry) UpdateUser(name, replacement string, change func(*Permissions)) error {
	return r.update(func(data *registryData) error {
		user, err := data.userByName(name)
		if err != nil {
			return err
		}
		if user.DeletedAt != nil {
			return errors.New("user is deleted")
		}
		if replacement != "" && replacement != name {
			replacement = strings.TrimSpace(replacement)
			if !validName(replacement) {
				return errors.New("invalid username")
			}
			if other, err := data.userByName(replacement); err == nil && other.ID != user.ID {
				return errors.New("username already exists")
			}
			user.Name = replacement
		}
		change(&user.Permissions)
		if !user.Permissions.valid() {
			return errors.New("invalid user permissions")
		}
		return nil
	})
}

func (r Registry) DeleteUser(name string) error {
	var ids []string
	if err := r.update(func(data *registryData) error {
		user, err := data.userByName(name)
		if err != nil {
			return err
		}
		if user.DeletedAt == nil {
			user.DeletedAt = nowUTC()
		}
		for i := range data.Keys {
			rec := &data.Keys[i]
			if rec.UserID() == user.ID {
				rec.revoke()
				ids = append(ids, rec.ID)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if r.postgres() {
		return nil // Replicas observe the atomic revocation through the watcher.
	}
	// The impact becomes durable first. ACKs confirm cutoff of active operations.
	var err error
	for _, id := range ids {
		err = errors.Join(err, r.RevokeManaged(id))
	}
	return err
}

func (d *registryData) userByID(id string) (*User, error) {
	for i := range d.Users {
		if d.Users[i].ID == id {
			return &d.Users[i], nil
		}
	}
	return nil, errors.New("no user with that ID")
}

func (d *registryData) userByName(name string) (*User, error) {
	for i := range d.Users {
		if d.Users[i].Name == name {
			return &d.Users[i], nil
		}
	}
	return nil, errors.New("no user with that name")
}

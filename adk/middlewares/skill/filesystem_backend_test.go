/*
 * Copyright 2025 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package skill

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cloudwego/eino/adk/filesystem"
)

func TestNewBackendFromFilesystem(t *testing.T) {
	ctx := context.Background()

	t.Run("nil config returns error", func(t *testing.T) {
		backend, err := NewBackendFromFilesystem(ctx, nil)
		assert.Nil(t, backend)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "config is required")
	})

	t.Run("nil backend returns error", func(t *testing.T) {
		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			BaseDir: "/skills",
		})
		assert.Nil(t, backend)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "backend is required")
	})

	t.Run("empty baseDir returns error", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "",
		})
		assert.Nil(t, backend)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "baseDir is required")
	})

	t.Run("valid config succeeds", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		})
		assert.NoError(t, err)
		assert.NotNil(t, backend)
	})
}

func TestFilesystemBackend_List(t *testing.T) {
	ctx := context.Background()

	t.Run("empty directory returns empty list", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/.keep",
			Content:  "",
		})

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		})
		require.NoError(t, err)

		skills, err := backend.List(ctx)
		assert.NoError(t, err)
		assert.Empty(t, skills)
	})

	t.Run("directory with no SKILL.md files returns empty list", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/subdir/other.txt",
			Content:  "some content",
		})

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		})
		require.NoError(t, err)

		skills, err := backend.List(ctx)
		assert.NoError(t, err)
		assert.Empty(t, skills)
	})

	t.Run("files in root directory are ignored", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/SKILL.md",
			Content: `---
name: root-skill
description: Root skill
---
Content`,
		})

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		})
		require.NoError(t, err)

		skills, err := backend.List(ctx)
		assert.NoError(t, err)
		assert.Empty(t, skills)
	})

	t.Run("valid skill directory returns skill", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/my-skill/SKILL.md",
			Content: `---
name: pdf-processing
description: Extract text and tables from PDF files, fill forms, merge documents.
license: Apache-2.0
metadata:
  author: example-org
  version: "1.0"
---
This is the skill content.`,
		})

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		})
		require.NoError(t, err)

		skills, err := backend.List(ctx)
		assert.NoError(t, err)
		require.Len(t, skills, 1)
		assert.Equal(t, "pdf-processing", skills[0].Name)
		assert.Equal(t, "Extract text and tables from PDF files, fill forms, merge documents.", skills[0].Description)
	})

	t.Run("multiple skill directories returns all skills", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/skill-1/SKILL.md",
			Content: `---
name: skill-1
description: First skill
---
Content 1`,
		})
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/skill-2/SKILL.md",
			Content: `---
name: skill-2
description: Second skill
---
Content 2`,
		})

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		})
		require.NoError(t, err)

		skills, err := backend.List(ctx)
		assert.NoError(t, err)
		assert.Len(t, skills, 2)

		names := []string{skills[0].Name, skills[1].Name}
		assert.Contains(t, names, "skill-1")
		assert.Contains(t, names, "skill-2")
	})

	t.Run("malformed skill files are skipped with warnings", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		for path, content := range map[string]string{
			"/skills/bad-delimiter/SKILL.md": "No frontmatter here",
			"/skills/bad-yaml/SKILL.md":      "---\nname: [invalid yaml\n---\nContent",
			"/skills/good/SKILL.md":          "---\nname: good\ndescription: Valid skill\n---\nContent",
		} {
			require.NoError(t, fsBackend.Write(ctx, &filesystem.WriteRequest{FilePath: path, Content: content}))
		}
		warnings := map[string]error{}
		backend, err := NewBackendFromFilesystemWithWarning(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		}, func(path string, err error) {
			warnings[path] = err
		})
		require.NoError(t, err)
		skills, err := backend.List(ctx)
		require.NoError(t, err)
		require.Len(t, skills, 1)
		assert.Equal(t, "good", skills[0].Name)
		require.Len(t, warnings, 2)
		require.ErrorContains(t, warnings["/skills/bad-delimiter/SKILL.md"], "failed to parse frontmatter")
		require.ErrorContains(t, warnings["/skills/bad-yaml/SKILL.md"], "failed to unmarshal frontmatter")
		got, err := backend.Get(ctx, "good")
		require.NoError(t, err)
		assert.Equal(t, "Content", got.Content)
		_, err = backend.Get(ctx, "bad-yaml")
		require.ErrorContains(t, err, "skill not found")
	})

	t.Run("non-existent baseDir returns empty list", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/path/that/does/not/exist",
		})
		require.NoError(t, err)

		skills, err := backend.List(ctx)
		assert.NoError(t, err)
		assert.Empty(t, skills)
	})

	t.Run("deeply nested SKILL.md is ignored", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/valid-skill/SKILL.md",
			Content: `---
name: valid-skill
description: Valid skill
---
Content`,
		})
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/deep/nested/SKILL.md",
			Content: `---
name: nested-skill
description: Nested skill
---
Content`,
		})

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		})
		require.NoError(t, err)

		skills, err := backend.List(ctx)
		assert.NoError(t, err)
		assert.Len(t, skills, 1)
		assert.Equal(t, "valid-skill", skills[0].Name)
	})
}

func TestFilesystemBackend_Get(t *testing.T) {
	ctx := context.Background()

	t.Run("skill not found returns error", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/.keep",
			Content:  "",
		})

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		})
		require.NoError(t, err)

		skill, err := backend.Get(ctx, "non-existent")
		assert.Error(t, err)
		assert.Empty(t, skill)
		assert.Contains(t, err.Error(), "skill not found")
	})

	t.Run("existing skill is returned", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/test-skill/SKILL.md",
			Content: `---
name: test-skill
description: Test skill description
---
Test content here.`,
		})

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		})
		require.NoError(t, err)

		skill, err := backend.Get(ctx, "test-skill")
		assert.NoError(t, err)
		assert.Equal(t, "test-skill", skill.Name)
		assert.Equal(t, "Test skill description", skill.Description)
		assert.Equal(t, "Test content here.", skill.Content)
	})

	t.Run("get specific skill from multiple", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		for _, name := range []string{"alpha", "beta", "gamma"} {
			_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
				FilePath: "/skills/" + name + "/SKILL.md",
				Content: `---
name: ` + name + `
description: Skill ` + name + `
---
Content for ` + name,
			})
		}

		backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
			Backend: fsBackend,
			BaseDir: "/skills",
		})
		require.NoError(t, err)

		skill, err := backend.Get(ctx, "beta")
		assert.NoError(t, err)
		assert.Equal(t, "beta", skill.Name)
		assert.Equal(t, "Skill beta", skill.Description)
		assert.Equal(t, "Content for beta", skill.Content)
	})
}

func TestParseFrontmatter(t *testing.T) {
	t.Run("valid frontmatter", func(t *testing.T) {
		data := `---
name: test
description: test description
---
This is the content.`

		fm, content, err := parseFrontmatter(data)
		assert.NoError(t, err)
		assert.Equal(t, "name: test\ndescription: test description", fm)
		assert.Equal(t, "This is the content.", content)
	})

	t.Run("frontmatter with multiline content", func(t *testing.T) {
		data := `---
name: test
---
Line 1
Line 2
Line 3`

		fm, content, err := parseFrontmatter(data)
		assert.NoError(t, err)
		assert.Equal(t, "name: test", fm)
		assert.Equal(t, "Line 1\nLine 2\nLine 3", content)
	})

	t.Run("frontmatter with leading/trailing whitespace", func(t *testing.T) {
		data := `  
---
name: test
---
Content  `

		fm, content, err := parseFrontmatter(data)
		assert.NoError(t, err)
		assert.Equal(t, "name: test", fm)
		assert.Equal(t, "Content", content)
	})

	t.Run("missing opening delimiter returns error", func(t *testing.T) {
		data := `name: test
---
Content`

		fm, content, err := parseFrontmatter(data)
		assert.Error(t, err)
		assert.Empty(t, fm)
		assert.Empty(t, content)
		assert.Contains(t, err.Error(), "does not start with frontmatter delimiter")
	})

	t.Run("missing closing delimiter returns error", func(t *testing.T) {
		data := `---
name: test
Content without closing`

		fm, content, err := parseFrontmatter(data)
		assert.Error(t, err)
		assert.Empty(t, fm)
		assert.Empty(t, content)
		assert.Contains(t, err.Error(), "closing delimiter not found")
	})

	t.Run("empty frontmatter", func(t *testing.T) {
		data := `---
---
Content only`

		fm, content, err := parseFrontmatter(data)
		assert.NoError(t, err)
		assert.Empty(t, fm)
		assert.Equal(t, "Content only", content)
	})

	t.Run("empty content", func(t *testing.T) {
		data := `---
name: test
---`

		fm, content, err := parseFrontmatter(data)
		assert.NoError(t, err)
		assert.Equal(t, "name: test", fm)
		assert.Empty(t, content)
	})

	t.Run("content with --- inside", func(t *testing.T) {
		data := `---
name: test
---
Content with --- in the middle`

		fm, content, err := parseFrontmatter(data)
		assert.NoError(t, err)
		assert.Equal(t, "name: test", fm)
		assert.Equal(t, "Content with --- in the middle", content)
	})
}

func TestLoadSkillFromFile(t *testing.T) {
	ctx := context.Background()

	t.Run("valid skill file", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/SKILL.md",
			Content: `---
name: file-skill
description: Skill from file
---
File skill content.`,
		})

		backend := &filesystemBackend{backend: fsBackend, baseDir: "/skills"}
		skill, err := backend.loadSkillFromFile(ctx, "/skills/SKILL.md")
		assert.NoError(t, err)
		assert.Equal(t, "file-skill", skill.Name)
		assert.Equal(t, "Skill from file", skill.Description)
		assert.Equal(t, "File skill content.", skill.Content)
		assert.Equal(t, "/skills", skill.BaseDirectory)
	})

	t.Run("non-existent file returns error", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		backend := &filesystemBackend{backend: fsBackend, baseDir: "/tmp"}
		skill, err := backend.loadSkillFromFile(ctx, "/path/to/nonexistent/SKILL.md")
		assert.Error(t, err)
		assert.Empty(t, skill)
		assert.Contains(t, err.Error(), "failed to read file")
	})

	t.Run("invalid yaml in frontmatter returns error", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/SKILL.md",
			Content: `---
name: [invalid yaml
---
Content`,
		})

		backend := &filesystemBackend{backend: fsBackend, baseDir: "/skills"}
		skill, err := backend.loadSkillFromFile(ctx, "/skills/SKILL.md")
		assert.Error(t, err)
		assert.Empty(t, skill)
		assert.Contains(t, err.Error(), "failed to unmarshal frontmatter")
	})

	t.Run("content with extra whitespace is trimmed", func(t *testing.T) {
		fsBackend := filesystem.NewInMemoryBackend()
		_ = fsBackend.Write(ctx, &filesystem.WriteRequest{
			FilePath: "/skills/SKILL.md",
			Content: `---
name: trimmed-skill
description: desc
---

   Content with whitespace   

`,
		})

		backend := &filesystemBackend{backend: fsBackend, baseDir: "/skills"}
		skill, err := backend.loadSkillFromFile(ctx, "/skills/SKILL.md")
		assert.NoError(t, err)
		assert.Equal(t, "Content with whitespace", skill.Content)
	})
}

type skillReadFailureBackend struct {
	filesystem.Backend
}

func (b *skillReadFailureBackend) Read(context.Context, *filesystem.ReadRequest) (*filesystem.FileContent, error) {
	return nil, errors.New("read unavailable")
}

func TestFilesystemBackendReadFailureIsNotSkipped(t *testing.T) {
	ctx := context.Background()
	fs := filesystem.NewInMemoryBackend()
	require.NoError(t, fs.Write(ctx, &filesystem.WriteRequest{
		FilePath: "/skills/good/SKILL.md",
		Content:  "---\nname: good\n---\nContent",
	}))
	backend, err := NewBackendFromFilesystemWithWarning(ctx, &BackendFromFilesystemConfig{
		Backend: &skillReadFailureBackend{Backend: fs},
		BaseDir: "/skills",
	}, func(path string, err error) {
		t.Fatalf("unexpected warning for %s: %v", path, err)
	})
	require.NoError(t, err)
	_, err = backend.List(ctx)
	require.ErrorContains(t, err, "read unavailable")
	_, err = backend.Get(ctx, "good")
	require.ErrorContains(t, err, "read unavailable")
}

func TestBackendFromFilesystemConfigRemainsComparable(t *testing.T) {
	cfg := BackendFromFilesystemConfig{
		Backend: filesystem.NewInMemoryBackend(),
		BaseDir: "/skills",
	}
	configs := map[BackendFromFilesystemConfig]bool{cfg: true}
	assert.True(t, configs[cfg])
	}

func TestFilesystemBackendDefaultSkipsMalformedSkill(t *testing.T) {
	ctx := context.Background()
	fs := filesystem.NewInMemoryBackend()
	require.NoError(t, fs.Write(ctx, &filesystem.WriteRequest{
		FilePath: "/skills/bad/SKILL.md",
		Content:  "No frontmatter",
	}))
	backend, err := NewBackendFromFilesystem(ctx, &BackendFromFilesystemConfig{
		Backend: fs,
		BaseDir: "/skills",
	})
	require.NoError(t, err)
	skills, err := backend.List(ctx)
	require.NoError(t, err)
	assert.Empty(t, skills)
}

func TestStripLineNumbersPreservesTabs(t *testing.T) {
	raw := "---\nname: tab-skill\ndescription: \"a\tb\"\n---\ncode:\n\tgo test ./...\t# comment\n1\tAlice\n2\tBob"
	numbered := "     1\t---\n     2\tname: tab-skill\n     3\t---\n     4\tcode:\n     5\t\tgo test ./...\t# comment\n"
	want := "---\nname: tab-skill\n---\ncode:\n\tgo test ./...\t# comment\n"
	assert.Equal(t, raw, stripLineNumbers(raw))
	assert.Equal(t, want, stripLineNumbers(numbered))
	assert.Equal(t, "a\r\n\tb\r\n", stripLineNumbers("1\ta\r\n2\t\tb\r\n"))

	for _, input := range []string{"", "1\tAlice\n3\tBob", "0\tAlice\n1\tBob", "01\tAlice\n02\tBob", "+1\tAlice", "1\tAlice\nplain\tBob"} {
		assert.Equal(t, input, stripLineNumbers(input))
	}
}

func TestLoadSkillFromFilePreservesTabs(t *testing.T) {
	ctx := context.Background()
	body := "Makefile:\n" + "\x60\x60\x60makefile\ntest:\n\tgo test ./...\t# comment\n\x60\x60\x60\n\n1\tAlice\n2\tBob"
	raw := "---\nname: tab-skill\ndescription: \"a\tb\"\n---\n" + body
	for _, tc := range []struct {
		name string
		data string
	}{
		{"raw", raw},
		{"legacy numbered", "     1\t---\n     2\tname: tab-skill\n     3\tdescription: \"a\tb\"\n     4\t---\n     5\tMakefile:\n     6\t\x60\x60\x60makefile\n     7\ttest:\n     8\t\tgo test ./...\t# comment\n     9\t\x60\x60\x60\n    10\t\n    11\t1\tAlice\n    12\t2\tBob\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := filesystem.NewInMemoryBackend()
			require.NoError(t, fs.Write(ctx, &filesystem.WriteRequest{
				FilePath: "/skills/tab-skill/SKILL.md",
				Content:  tc.data,
			}))
			backend := &filesystemBackend{backend: fs, baseDir: "/skills"}
			sk, err := backend.loadSkillFromFile(ctx, "/skills/tab-skill/SKILL.md")
			require.NoError(t, err)
			assert.Equal(t, "tab-skill", sk.Name)
			assert.Equal(t, "a\tb", sk.Description)
			assert.Equal(t, body, sk.Content)
		})
	}
}

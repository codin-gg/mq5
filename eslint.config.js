import neostandard from 'neostandard'

export default [
  ...neostandard(),
  {
    languageOptions: {
      ecmaVersion: 2026
    },
    rules: {
      'no-unused-vars': ['error', {
        args: 'none',
        caughtErrors: 'none',
        ignoreRestSiblings: true,
        vars: 'all',
        varsIgnorePattern: '^_'
      }]
    }
  }
]
